using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Synx.Common.Abstractions;
using Synx.Common.Progressing.Handler;
using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Copiers.ParallelCopier;

public sealed class ParallelCopier : CopierBase<ICopyTask, CopyTaskList<ICopyTask>>
{
    #region Copier Units Properties

    public long TotalBufferSize { get; init; }
    public int IoBufferSize { get; init; }
    public int ParallelsCount { get; init; }
    private readonly int _chunkSize;
    
    private readonly IMemoryOwner<byte>[] _buffers;
    private readonly List<ParallelCopierUnit> _units = new();
    private readonly ConcurrentQueue<long> _chunks = new();
    private readonly List<Task> _tasks = new();

    private readonly SemaphoreSlim _semaphore;

    private ConcurrentQueue<ICopyTask> _multiFileTasks = new();

    private long _pointer;

    #endregion

    public ParallelCopier(
        CopyTaskList<ICopyTask> copyTaskList,
        int parallelsCount,
        int ioBufferSize,
        int totalBufferSize,
        CancellationTokenSource? cancellationTokenSource = null, 
        NumericalProgressChangedEventHandler? progressChanged = null,
        int reportingInterval = 1000,
        bool flushAfterWrite = false)
    :base(copyTaskList, cancellationTokenSource, flushAfterWrite)
    {
        ParallelsCount = parallelsCount;
        IoBufferSize = ioBufferSize;
        TotalBufferSize = totalBufferSize;
        
        _buffers = new IMemoryOwner<byte>[parallelsCount];
        _chunkSize = (int)Math.Ceiling((double)TotalBufferSize / ParallelsCount);
        _semaphore = new SemaphoreSlim(0, parallelsCount);
        
        for (var i = 0; i < parallelsCount; i++)
        {
            var cu = new ParallelCopierUnit(_buffers[i], ChangeChunk)
            {
                IoBufferSize = IoBufferSize,
                SemaphoreSlim = _semaphore,
                CancellationToken = CancellationTokenSource.Token,
                ErrorHandler = MarkAsError
            };
            _units.Add(cu);
        }

        ProgressReportingInterval = reportingInterval;
        WriterProgressReported += progressChanged;
        InitializeProgressHelpers();
    }

    #region PreProcess & Initialize

    public override void PreProcess()
    {
        FileSize = CopyTask.Source.Size ?? 0;
        
        var chunksCount = (int)Math.Ceiling((double)FileSize / _chunkSize);
        for (var i = 0; i < chunksCount; i++)
        {
            var position = i * (long)_chunkSize;
            _chunks.Enqueue(position);
        }
        
        // var lastChunkSize = (int)(_chunkSize - (_chunkSize * ParallelsCount + size));
        foreach (var u in _units)
        {
            if(!_chunks.TryDequeue(out var p))
                break;

            u.Source = CopyTask.Source.Path.Absolute;
            u.Target = CopyTask.Target.Path.Absolute;
            u.Position = p;
            u.Length = _chunkSize;
        }
        
        ResetProgressHelpers();
    }

    private void RentBuffers(int chunkSize)
    {
        for (var i = 0; i < ParallelsCount; i++)
        {
            _buffers[i] = MemoryPool<byte>.Shared.Rent(chunkSize);
            _units[i].Buffer = _buffers[i];
        }
    }

    protected override void InitializeProgressHelpers()
    {
        base.InitializeProgressHelpers();
        PollingTimer.Elapsed += (_, _) => { ProgressHelper.SetCurrent(CalculatePointer()); };
    }

    private void ResetProgressHelpers()
    {
        ProgressHelper.Reset();
        ProgressHelper.Maximum = FileSize;
    }

    #endregion

    #region Multi-file Parallel Processing
    
    private bool ChangeTask(ParallelCopierUnit unit)
    {
        if (_multiFileTasks.IsEmpty)
        {
            Console.WriteLine("Detected multi-files parallel process completed.");
            return false;
        }

        try
        {
            _multiFileTasks.TryDequeue(out var newT);
            if (newT is null) return false;
            
            unit.Position = 0;
            unit.Source = newT.Source.Path.Absolute;
            unit.Target = newT.Target.Path.Absolute;
            unit.IoBufferSize = newT.IoBufferSize;
            unit.Length = (int)newT.Source.Size!;
        }
        catch
        {
            return false;
        }

        return true;
    }

    private async Task ProcessMultiFileAsync()
    {
        foreach (var u in _units)
        {
            u.ChangeChunkFunc = ChangeTask;
        }

        await Task.WhenAll(_tasks);
    }

    #endregion

    #region Processing
    
    private bool ChangeChunk(ParallelCopierUnit unit)
    {
        if (_chunks.IsEmpty)
        {
            Console.WriteLine("Detected completed.");
            return false;
        }
        
        try
        {
            _chunks.TryDequeue(out var newP);
            unit.Position = newP;
        }
        catch
        {
            return false;
        }

        return true;
    }

    public override async Task ProcessAsync()
    {
        RentBuffers(_chunkSize);
        _semaphore.Release(ParallelsCount);
        
        foreach (var t in CopyTaskList)
        {
            Status = ProcessorStatus.Ready;
            CopyTask = t;
            PreProcess();
            if (CopyTask.Status.HasFlag(ItemStatus.Error) || CopyTask.Status.HasFlag(ItemStatus.Cancelled) || CopyTask.Exception != null)
                continue;
            
            if (CopyTask.Source.Size < _chunkSize)
            {
                _multiFileTasks.Enqueue(CopyTask);
                continue;
            }
            
            PollingTimer.Start();
            
            Resume();
            t.Status = ItemStatus.BeingProcessed;
            foreach(var u in _units)
                _tasks.Add(u.ReadAndWriteChunkAsync());
            await Task.WhenAll(_tasks);

            PollingTimer.Stop();
            
            t.Status = ItemStatus.Processed;
            SetStatus(ProcessorStatus.Ready);
        }

        await ProcessMultiFileAsync();
    }

    #endregion

    #region Controlling

    public override void Pause()
    {
        SetStatus(ProcessorStatus.Paused);
    }

    public override void Resume()
    {
        SetStatus(ProcessorStatus.Processing);
    }

    #endregion

    #region Utils

    private long CalculatePointer()
    {
        return _units.Sum(u => u.Pointer);
    }

    protected override void MarkAsError(Exception message)
    {
        Status = ProcessorStatus.Paused;
        
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
        
        Debug.WriteLine(message);
    }

    #endregion
}