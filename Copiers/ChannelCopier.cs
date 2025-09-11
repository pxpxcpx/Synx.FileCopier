using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;
using Synx.Common;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.Common.FileSystem.Providers.File;
using Synx.Common.Models.ProducerConsumer.Channel;
using Synx.Common.Progress;
using Synx.Common.Utils;
using Synx.Common.Verification.Interfaces;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Copiers.ChannelOperators;
using Synx.FileCopier.Structures;
using Synx.FileCopier.TaskList;

namespace Synx.FileCopier.Copiers;

public class ChannelCopier : ChannelDispatcher<ChannelFileReader, ChannelFileWriter, BufferBlock>, ICopier
{
    #region Fields & Properties
    
    public readonly IFileSystem FileSystemProvider  = SingleFileSystem.Instance;
    private ChannelFileReader _reader;
    private ChannelFileWriter _writer;
    private string _rFilePath;
    
    public ICopyTask CopyTask { get; set; }
    public CopyTaskList<ICopyTask> CopyTaskList { get; set; }
    
    private long _processingIndex;
    
    // 当前处理文件相关
    #region Task & File Info

    private long FileSize { get; set; }
    private long _readerPointer;
    private long _writerPointer;
    private readonly CancellationTokenSource _cancellationTokenSource;
    private readonly CancellationToken _cancellationToken;

    #endregion
    
    // 校验器
    #region Validation

    private bool _usingVerifier;
    private IEncryptGenerator? _encryptGenerator;

    #endregion
    
    // 缓冲区&性能相关
    #region Buffer & Performance

    private readonly int _streamBufferSize;
    private MemoryPool<byte> _bufferPool;
    private int _blockCount;
    private SemaphoreSlim _readerSemaphore;

    #endregion

    // 进度报送与状态
    #region Progress & Status

    private ProcessorStatus _processorStatus = ProcessorStatus.Ready;
    private float _intervalsPerSecond;
    public int TimeIntervalToUpdateProgress { get; init; } = 1000;
    
    public ProcessorStatus ProcessorStatus
    {
        get => _processorStatus;
        private set => SetStatus(value);
    }
    
    public TimedNumericalProgressHelper ReaderProgressHelper { get; private set; }
    public TimedNumericalProgressHelper WriterProgressHelper { get; private set; }
    public TimedNumericalProgressHelper CopyTaskListProgressHelper { get; private set; }

    #endregion

    #endregion
    
    public ChannelCopier(CopyTaskList<ICopyTask> copyCopyTaskList)
    {
        CopyTask = copyCopyTaskList[0];
        CopyTaskList = copyCopyTaskList;
        _streamBufferSize = Definition.MiB * 8;

        if (CopyTaskList.VerifyMethod is not VerifyMethod.Disabled)
        {
            _usingVerifier = true;
            _encryptGenerator = CopyTaskList.EncryptGenerator;
        }
        _cancellationTokenSource = new CancellationTokenSource();
        _cancellationToken = _cancellationTokenSource.Token;
        _bufferPool = MemoryPool<byte>.Shared;
        
        Channel = System.Threading.Channels.Channel.CreateUnbounded<BufferBlock>
            (new UnboundedChannelOptions { SingleReader = true });
    }

    // TODO: Edit this constructor when the ChannelCopier is stable
    public ChannelCopier(CopyTaskList<ICopyTask> copyCopyTaskList, ReplicatorProgressHelper replicatorProgressHelper) 
        : this(copyCopyTaskList)
    {
        InitializeProgressHelpers();
        CopyTaskListProgressHelper = new TimedNumericalProgressHelper(
            CopyTaskList.Count, 
            TimeIntervalToUpdateProgress,
            _ =>
            {
                Console.ForegroundColor = ConsoleColor.Blue;
                Console.WriteLine($"[CopyTaskList] Processing Task {_processingIndex + 1}/{CopyTaskList.Count}");
                Console.ResetColor();
            },
            (_, _) => { },
            () => { });
                
        CopyTaskListProgressHelper.Reset();
        CopyTaskListProgressHelper.Maximum = CopyTaskList.Count;
    }
    
    public ChannelCopier(IFileSystem fileSystem,
        CopyTaskList<ICopyTask> copyCopyTaskList,
        ReplicatorProgressHelper replicatorProgressHelper) 
        : this(copyCopyTaskList, replicatorProgressHelper)
    {
        FileSystemProvider = fileSystem;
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
            CopyTask.IsCanceled = true;
            CopyTask.Exception = ex;
            throw new Exception("[ERR] Copier: Error while pre-processing\n", ex);
        }
        
        if (FileSize <= 0 || CopyTask.BufferSize <= 0 || CopyTask.BlockBufferSize <= 0)
        {
            var ex = new FileLoadException("[ERR] Copier: File size or buffer is zero or negative.");
            MarkAsError(ex);
            return;
        }
        
        _blockCount = CopyTask.BufferSize / CopyTask.BlockBufferSize;
        _readerSemaphore = new SemaphoreSlim(0, _blockCount);
    }
    
    private void CreateFileSafely()
    {
        // TODO: 优化新建方式与检查
        var target = CopyTask.Target.Create()
                     ?? CopyTask.Target.Create(FileConflictResolution.New);
        
        if (target is null)
        {
            var ex = new FileLoadException("[ERR] Copier: Failed to create target file.");
            MarkAsError(ex);
            throw ex;
        }
        
        _rFilePath = target.Path.Absolute;
        target.Refresh();
    }

    private void InitializeChannelOperators()
    {
        _reader = new ChannelFileReader
        {
            Path = CopyTask.Source.Path.Absolute,
            FileSize = FileSize,
            FileSystemProvider = FileSystemProvider,
            IoBufferSize = _streamBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            BufferPool = _bufferPool,
            Semaphore = _readerSemaphore,
            ProcessorStatus = ProcessorStatus
        };
        _writer = new ChannelFileWriter
        {
            Path = _rFilePath,
            FileSize = FileSize,
            FileSystemProvider = FileSystemProvider,
            IoBufferSize = _streamBufferSize,
            BlockBufferSize = CopyTask.BlockBufferSize,
            Semaphore = _readerSemaphore,
            ProcessorStatus = ProcessorStatus,
            FlushAfterWrite = false,
        };

        RegisterProducer(_reader);
        RegisterCustomer(_writer);
        
        _reader.ProgressChanging += (x) =>
        {
            _readerPointer = x;
            ReaderProgressHelper.SetCurrent(_readerPointer);
        };
        _writer.ProgressChanging += (x) =>
        {
            _writerPointer = x;
            WriterProgressHelper.SetCurrent(_writerPointer);
        };
        _writer.OnCompleted += () =>
        {
            ProcessorStatus = ProcessorStatus.Completed;
            CopyTask.IsCompleted = true;
        };
    }
    
    private void InitializeProgressHelpers()
    {
        ReaderProgressHelper = new TimedNumericalProgressHelper(
            FileSize,
            TimeIntervalToUpdateProgress,
            _ => { },
            (_, args) => Console.WriteLine($"[{args.Count * args.Interval/1000}s] " +
                                           $"Rp: {args.Current}/{args.Maximum} - " +
                                           $"{args.Progress} - {((long)args.Speed * (long)_intervalsPerSecond).ChangeAuto()}/s"),
            () => { });

        WriterProgressHelper = new TimedNumericalProgressHelper(
            FileSize,
            TimeIntervalToUpdateProgress,
            _ => { },
            (_, args) => Console.WriteLine($"[{args.Count * args.Interval/1000}s] " +
                                           $"Wp: {args.Current}/{args.Maximum} - " +
                                           $"{args.Progress} - {((long)args.Speed * (long)_intervalsPerSecond).ChangeAuto()}/s"),
            () => { });
    }

    private void ResetProgressHelpers()
    {
        _intervalsPerSecond = 1000 / (float)TimeIntervalToUpdateProgress;
        
        ReaderProgressHelper.Reset();
        ReaderProgressHelper.ResetTimer();
        ReaderProgressHelper.Maximum = FileSize;
        
        WriterProgressHelper.Reset();
        WriterProgressHelper.ResetTimer();
        WriterProgressHelper.Maximum = FileSize;
    }

    #endregion
    
    #region Processing Methods
        
    private void ChangeTask(ICopyTask newTask)
    {
        ProcessorStatus = ProcessorStatus.Ready;
        CopyTask = newTask;
        CopyTaskListProgressHelper.Current++;
        Console.WriteLine($"{newTask.Source.Path.Absolute}" +
                          $" -> {newTask.Target.Path.Absolute}" +
                          $"Real target: {_rFilePath}");
    }
    
    /// <summary>
    /// 异步处理
    /// </summary>
    public async Task ProcessAsync()
    {
        CopyTaskListProgressHelper.Start();
        // 遍历任务列表
        for (var i = 0; i < CopyTaskList.Count; i++)
        {
            _processingIndex = i;
            ChangeTask(CopyTaskList[i]);
            PreProcess();
            if(CopyTask.IsUserCanceled || CopyTask.IsCanceled || CopyTask.IsFaulted || CopyTask.Exception != null)
                continue;

            // 开始计时
            ReaderProgressHelper.Start();
            WriterProgressHelper.Start();
            
            // 释放开始信号
            ProcessorStatus = ProcessorStatus.Working;
            _readerSemaphore.Release(_blockCount);
            // 处理当前任务
            await Task.WhenAll(_reader.ReadAsync(), _writer.WriteAsync());
            Console.WriteLine();
            
            // 结束计时
            ReaderProgressHelper.Stop();
            WriterProgressHelper.Stop();
            
            // 处理完成，更新CopyTask状态
            CopyTask.IsCompleted = true;
            CopyTaskList[i] = CopyTask;
        }
        
        Channel.Writer.Complete();
        CopyTaskListProgressHelper.Stop();
        ProcessorStatus = ProcessorStatus.Completed;
    }

    #endregion
    
    #region Status Control & Progressing

    private void SetStatus(ProcessorStatus status)
    {
        Console.Write($"ProcessorStatus: {Enum.GetName(typeof(ProcessorStatus), _processorStatus)}");
        _processorStatus = status;
        try
        {
            _reader.ProcessorStatus = _processorStatus;
            _writer.ProcessorStatus = _processorStatus;
        }
        catch (NullReferenceException ex)
        {
            Debug.WriteLine($"[INFO] NullReferenceException at SetStatus(): {ex.Message}");
            Debug.Write("Possible cause: _reader or _writer is not initialized yet.");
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
        SetStatus(ProcessorStatus.Working);
    }
    
    #endregion
    
    #region Utility Methods
    
    private void MarkAsError(Exception message)
    {
        ProcessorStatus = ProcessorStatus.Paused;
        Debug.WriteLine(message);
        CopyTask.IsFaulted = true;
        CopyTask.Exception = message;
    }
    
    #endregion
}