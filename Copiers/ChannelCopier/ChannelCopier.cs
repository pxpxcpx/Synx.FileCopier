using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;
using Synx.Common.Abstractions;
using Synx.Common.Progressing.Handler;
using Synx.Common.Utils;
using Synx.FileCopier.Events;
using Synx.FileCopier.Models.Buffering;
using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Copiers.ChannelCopier;

public sealed class ChannelCopier : CopierBase<ICopyTask, CopyTaskList<ICopyTask>>
{
    #region Fields & Properties
    
    public Channel<BufferBlock> Channel { get; set; }
    private ChannelFileReader? _fileReader;
    private ChannelFileWriter? _fileWriter;

    private int _processingIndex;
    
    private readonly MemoryPool<byte> _bufferPool;
    private int _blockCount;
    private SemaphoreSlim _readerSemaphore;

    private long _TaskListPointer;
    private long _singleFilePointer;

    #endregion

    public ChannelCopier(CopyTaskList<ICopyTask> copyTaskList,
        CancellationTokenSource? cancellationTokenSource = null, bool flushAfterWrite = false)
    :base(copyTaskList, cancellationTokenSource, flushAfterWrite)
    {
        CopyTask = copyTaskList[0];
        _bufferPool = MemoryPool<byte>.Shared;
        Channel = System.Threading.Channels.Channel.CreateUnbounded<BufferBlock>
            (new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
    }

    public ChannelCopier(
        CopyTaskList<ICopyTask> copyTaskList,
        NumericalProgressChangedEventHandler? singleFileProgressReportedHandler,
        NumericalProgressChangedEventHandler? copyTaskListProgressChangedHandler,
        CopyTaskCompletedEventHandler? copyTaskCompleted,
        int progressReportingInterval = 1000,
        CancellationTokenSource? cancellationTokenSource = null,
        bool flushAfterWrite = false)
    : this(copyTaskList, cancellationTokenSource, flushAfterWrite)
    {
        ProgressReportingInterval = progressReportingInterval;
        SingleFileProgressReported += singleFileProgressReportedHandler;
        CopyTaskListProgressReported += copyTaskListProgressChangedHandler;
        CopyTaskCompleted += copyTaskCompleted;
        InitializeProgressHelpers();
    }

    #region Pre-Processing & Initialization

    /// <summary>
    /// 预处理
    /// 由于在<see cref="ChangeTask"/>已经更换任务，故此处调用函数不传参
    /// </summary>
    /// <exception cref="Exception"></exception>
    public override void PreProcess()
    {
        CheckTask();
        CreateFileSafely();
        ResetProgressHelpers();
        InitializeChannelOperators();
    }

    protected override void CheckTask()
    {
        try
        {
            FileSize = CopyTask.Source.GetInfo().Size ?? 0;
            Debug.WriteLine($"Size: {FileSize.ChangeAuto()}");
        }
        catch (Exception ex)
        {
            CopyTask.Status |= ItemStatus.Error;
            CopyTask.Exception = ex;
            throw new Exception("[ERR] Copier: Error while pre-processing\n", ex);
        }

        if (FileSize <= 0 || CopyTask.TotalBufferSize <= 0 || CopyTask.BlockBufferSize <= 0)
        {
            var ex = new FileLoadException("[ERR] Copier: File size or buffer is zero or negative.");
            MarkAsError(ex);
            return;
        }

        _blockCount = CopyTask.TotalBufferSize / CopyTask.BlockBufferSize;
        _readerSemaphore = new SemaphoreSlim(0, _blockCount);
    }

    private void InitializeChannelOperators()
    {
        _fileReader = new ChannelFileReader
        {
            Path = CopyTask.Source.Path.Absolute,
            FileSize = FileSize,
            FileSystemProvider = FileSystemProvider,
            IoBufferSize = CopyTask.IoBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            TotalBufferSize = CopyTask.TotalBufferSize,
            BufferPool = _bufferPool,
            Semaphore = _readerSemaphore,
            CancellationToken = CancellationToken,
            ProcessorStatus = ProcessorStatus,
        };
        _fileWriter = new ChannelFileWriter
        {
            Path = SFilePath,
            FileSize = FileSize,
            FileSystemProvider = FileSystemProvider,
            IoBufferSize = CopyTask.IoBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            TotalBufferSize = CopyTask.TotalBufferSize,
            Semaphore = _readerSemaphore,
            CancellationToken = CancellationToken,
            ProcessorStatus = ProcessorStatus,
            FlushAfterWrite = FlushAfterWrite,
            ProgressChanged = WriterProgressChangedHandler,
        };

        _fileReader.DispatcherWriter = Channel.Writer;
        _fileWriter.DispatcherReader = Channel.Reader;

        _fileWriter.CompletedAction += () =>
        {
            ProcessorStatus = ProcessorStatus.Completed;
            CopyTask.Status = ItemStatus.Processed;
        };
    }

    protected override void InitializeProgressHelpers()
    {
        base.InitializeProgressHelpers();
        PollingTimer.Elapsed += DispatchProgressChangedEventArgs;
    }

    private void ResetProgressHelpers()
    {
        SingleTaskPointer = 0;
        SingleTaskProgressHelper.Reset();
        SingleTaskProgressHelper.Maximum = FileSize;
        CopyTaskListProgressHelper.Maximum = CopyTaskList.TotalSize;
    }

    #endregion

    #region Processing Methods

    private void ChangeTask(ICopyTask newTask)
    {
        ProcessorStatus = ProcessorStatus.Ready;
        CopyTask = newTask;
        PreProcess();
        Debug.WriteLine($"{newTask.Source.Path.Absolute} -> {SFilePath}");
    }

    /// <summary>
    /// 异步处理
    /// </summary>
    public override async Task ProcessAsync()
    {
        // 遍历任务列表
        for (var i = 0; i < CopyTaskList.Count; i++)
        {
            _processingIndex = i;
            ChangeTask(CopyTaskList[i]);
            
            ArgumentNullException.ThrowIfNull(_fileReader);
            ArgumentNullException.ThrowIfNull(_fileWriter);
            if (CopyTask.Status.HasFlag(ItemStatus.Error) || CopyTask.Status.HasFlag(ItemStatus.Cancelled) || CopyTask.Exception != null)
                continue;

            // 开始计时
            PollingTimer.Start();

            // 释放开始信号
            ProcessorStatus = ProcessorStatus.Processing;
            _readerSemaphore.Release(_blockCount);

            // 处理当前任务
            await Task.WhenAll(_fileReader.ReadAsync(), _fileWriter.WriteAsync());

            // 结束计时
            PollingTimer.Stop();

            // 处理完成，更新CopyTask状态
            CopyTask.Status |= ItemStatus.Processed;
            CopyTaskList[i] = CopyTask;

            OnCopyTaskCompleted(this, 
                new CopyTaskCompletedEventArgs(CopyTask, CopyTask.Status, ProcessorStatus, CopyTaskList, _processingIndex));
        }

        Channel.Writer.Complete();
        ProcessorStatus = ProcessorStatus.Completed;
    }
    
    public override void Resume()
    {
        _readerSemaphore.Release(_blockCount);
        base.Resume();
    }

    #endregion

    #region Utils

    protected override void SetStatus(ProcessorStatus status)
    {
        Debug.Write($"Status: {Enum.GetName(typeof(ProcessorStatus), ProcessorStatus)}");
        ProcessorStatus = status;

        if (_fileReader is not null && _fileWriter is not null)
        {
            _fileReader.ProcessorStatus = ProcessorStatus;
            _fileWriter.ProcessorStatus = ProcessorStatus;
        }

        Debug.Write($" -> {Enum.GetName(typeof(ProcessorStatus), ProcessorStatus)}\n\n");
    }

    protected override void MarkAsError(Exception message)
    {
        ProcessorStatus = ProcessorStatus.Paused;
        Debug.WriteLine(message);
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
    }

    #endregion
}