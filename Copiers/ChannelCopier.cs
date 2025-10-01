using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;
using Synx.Common;
using Synx.Common.Abstractions;
using Synx.Common.ComponentModel.ProducerConsumer.Channel;
using Synx.Common.IO.Providers.File;
using Synx.Common.Progressing;
using Synx.Common.Progressing.Handler;
using Synx.Common.Utils;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Copiers.ChannelOperators;
using Synx.FileCopier.Events;
using Synx.FileCopier.Models;
using Timer = System.Timers.Timer;

namespace Synx.FileCopier.Copiers;

public sealed class ChannelCopier : ChannelDispatcher<ChannelFileReader, ChannelFileWriter, BufferBlock>, ICopier
{
    #region Fields & Properties

    private readonly IFileSystem _fileSystemProvider = SingleFileSystem.Instance;
    private ChannelFileReader? _reader;
    private ChannelFileWriter? _writer;

    private int _processingIndex;
    public ICopyTask CopyTask { get; private set; }
    public CopyTaskList<ICopyTask> CopyTaskList { get; set; }

    // 当前处理文件相关

    #region Task & File Info

    private string _sFilePath = string.Empty;
    private long FileSize { get; set; }

    #endregion

    // 缓冲区&性能相关

    #region Buffer & Performance

    private readonly MemoryPool<byte> _bufferPool;
    private int _blockCount;
    private SemaphoreSlim _readerSemaphore;
    private readonly bool _flushAfterWrite;

    #endregion

    // 进度报送与状态

    #region Progress & Status

    private readonly CancellationTokenSource _cancellationTokenSource;
    private readonly CancellationToken _cancellationToken;
    private ProcessorStatus _processorStatus = ProcessorStatus.Ready;

    public ProcessorStatus ProcessorStatus
    {
        get => _processorStatus;
        private set => SetStatus(value);
    }

    private Timer _pollingTimer;
    public int ProgressReportingInterval { get; init; } = 1000;
    public NumericalProgressHelper ProgressHelper { get; private set; }

    public event CopyTaskCompletedEventHandler? CopyTaskCompleted;
    public event NumericalProgressChangedEventHandler? WriterProgressReported;

    #endregion

    #endregion

    public ChannelCopier(CopyTaskList<ICopyTask> copyCopyTaskList,
        CancellationTokenSource? cancellationTokenSource = null, bool flushAfterWrite = false)
    {
        CopyTask = copyCopyTaskList[0];
        CopyTaskList = copyCopyTaskList;

        _cancellationTokenSource = cancellationTokenSource ?? new CancellationTokenSource();
        _cancellationToken = _cancellationTokenSource.Token;
        _bufferPool = MemoryPool<byte>.Shared;
        _flushAfterWrite = flushAfterWrite;

        Channel = System.Threading.Channels.Channel.CreateUnbounded<BufferBlock>
            (new UnboundedChannelOptions { SingleReader = true, SingleWriter = true });
    }

    public ChannelCopier(CopyTaskList<ICopyTask> copyCopyTaskList,
        NumericalProgressChangedEventHandler? onProgressReported,
        CopyTaskCompletedEventHandler? copyTaskCompleted,
        int progressReportingInterval = 1000,
        CancellationTokenSource? cancellationTokenSource = null,
        bool flushAfterWrite = false)
        : this(copyCopyTaskList, cancellationTokenSource, flushAfterWrite)
    {
        ProgressReportingInterval = progressReportingInterval;
        WriterProgressReported += onProgressReported;
        CopyTaskCompleted += copyTaskCompleted;
        InitializeProgressHelpers();
    }

    #region Pre-Processing & Initialization

    /// <summary>
    /// 预处理
    /// 由于在<see cref="ChangeTask"/>已经更换任务，故此处调用函数不传参
    /// </summary>
    /// <exception cref="Exception"></exception>
    public void PreProcess()
    {
        CheckTask();

        CreateFileSafely();

        ResetProgressHelpers();
        InitializeChannelOperators();
    }

    private void CheckTask()
    {
        try
        {
            FileSize = CopyTask.Source.GetInfo().Size ?? 0;
            Console.WriteLine($"Size(bit): {FileSize} Size: {FileSize.ChangeAuto()}");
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

    private void CreateFileSafely()
    {
        var target = CopyTask.Target.Create()
                     ?? CopyTask.Target.Create(FileConflictResolution.New);

        if (target is null)
        {
            var ex = new FileLoadException("[ERR] Copier: Failed to create target file.");
            MarkAsError(ex);
            throw ex;
        }

        _sFilePath = target.Path.Absolute;
        target.Refresh();
    }

    private void InitializeChannelOperators()
    {
        _reader = new ChannelFileReader
        {
            Path = CopyTask.Source.Path.Absolute,
            FileSize = FileSize,
            FileSystemProvider = _fileSystemProvider,
            IoBufferSize = CopyTask.IoBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            TotalBufferSize = CopyTask.TotalBufferSize,
            BufferPool = _bufferPool,
            Semaphore = _readerSemaphore,
            CancellationToken = _cancellationToken,
            ProcessorStatus = ProcessorStatus,
        };
        _writer = new ChannelFileWriter
        {
            Path = _sFilePath,
            FileSize = FileSize,
            FileSystemProvider = _fileSystemProvider,
            IoBufferSize = CopyTask.IoBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            TotalBufferSize = CopyTask.TotalBufferSize,
            Semaphore = _readerSemaphore,
            CancellationToken = _cancellationToken,
            ProcessorStatus = ProcessorStatus,
            FlushAfterWrite = _flushAfterWrite,
        };

        RegisterProducer(_reader);
        RegisterCustomer(_writer);
        
        _writer.CompletedAction += () =>
        {
            ProcessorStatus = ProcessorStatus.Completed;
            CopyTask.Status = ItemStatus.Processed;
        };
    }

    private void InitializeProgressHelpers()
    {
        ProgressHelper = new NumericalProgressHelper(
            FileSize,
            _ => { },
            WriterProgressReported);

        _pollingTimer = new(ProgressReportingInterval);
        _pollingTimer.Elapsed += 
            (_, _) => { ProgressHelper.SetCurrent(_writer.WriterPointer); };
    }

    private void ResetProgressHelpers()
    {
        ProgressHelper.Reset();
        ProgressHelper.Maximum = FileSize;
    }

    #endregion

    #region Processing Methods

    private void ChangeTask(ICopyTask newTask)
    {
        ProcessorStatus = ProcessorStatus.Ready;
        CopyTask = newTask;
        Console.WriteLine($"{newTask.Source.Path.Absolute}" +
                          $" -> {newTask.Target.Path.Absolute}" +
                          $"Standardized target: {_sFilePath}");
    }

    /// <summary>
    /// 异步处理
    /// </summary>
    public async Task ProcessAsync()
    {
        // 遍历任务列表
        for (var i = 0; i < CopyTaskList.Count; i++)
        {
            _processingIndex = i;
            ChangeTask(CopyTaskList[i]);
            PreProcess();
            ArgumentNullException.ThrowIfNull(_reader);
            ArgumentNullException.ThrowIfNull(_writer);
            if (CopyTask.Status.HasFlag(ItemStatus.Error) || CopyTask.Status.HasFlag(ItemStatus.Cancelled) ||
                CopyTask.Exception != null)
                continue;

            // 开始计时
            _pollingTimer.Start();

            // 释放开始信号
            ProcessorStatus = ProcessorStatus.Processing;
            _readerSemaphore.Release(_blockCount);

            // 处理当前任务
            await Task.WhenAll(_reader.ReadAsync(), _writer.WriteAsync());
            Console.WriteLine();

            // 结束计时
            _pollingTimer.Stop();

            // 处理完成，更新CopyTask状态
            CopyTask.Status |= ItemStatus.Processed;
            CopyTaskList[i] = CopyTask;

            CopyTaskCompleted?.Invoke(this,
                new CopyTaskCompletedEventArgs(CopyTask, CopyTask.Status, _processorStatus, CopyTaskList,
                    _processingIndex));
        }

        Channel.Writer.Complete();
        ProcessorStatus = ProcessorStatus.Completed;
    }

    #endregion

    #region Status Control & Progressing

    private void SetStatus(ProcessorStatus status)
    {
        Console.Write($"ProcessorStatus: {Enum.GetName(typeof(ProcessorStatus), _processorStatus)}");
        _processorStatus = status;

        if (_reader is not null && _writer is not null)
        {
            _reader.ProcessorStatus = _processorStatus;
            _writer.ProcessorStatus = _processorStatus;
        }

        Console.Write($" -> {Enum.GetName(typeof(ProcessorStatus), _processorStatus)}\n\n");
    }

    public void Cancel()
    {
        _cancellationTokenSource.Cancel();
        SetStatus(ProcessorStatus.Cancelled);
    }

    public void Pause()
    {
        SetStatus(ProcessorStatus.Paused);
    }

    public void Resume()
    {
        _readerSemaphore.Release(_blockCount);
        SetStatus(ProcessorStatus.Processing);
    }

    #endregion

    #region Utility Methods

    private void MarkAsError(Exception message)
    {
        ProcessorStatus = ProcessorStatus.Paused;
        Debug.WriteLine(message);
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
    }

    #endregion
}