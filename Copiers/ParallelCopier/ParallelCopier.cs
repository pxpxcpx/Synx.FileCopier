using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Synx.Common.Abstractions;
using Synx.Common.Progressing.Handler;
using Synx.FileCopier.Events;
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
    private readonly Dictionary<ParallelCopierUnit, bool> _units = new();
    private readonly ConcurrentQueue<long> _chunks = new();
    private readonly ConcurrentQueue<int> _chunksLength = new();
    private readonly List<Task> _tasks = new();

    private readonly SemaphoreSlim _semaphore;

    private ConcurrentQueue<ICopyTask> _multiFileTasks = new();

    private long _pointer;

    #endregion

    public ParallelCopier(
        CopyTaskList<ICopyTask> copyTaskList,
        int parallelsCount,
        int totalBufferSize,
        int ioBufferSize,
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
                ProgressChangedHandler = WriterProgressChangedHandler,
                ErrorHandler = MarkAsError
            };
            _units.Add(cu, false);
        }

        ProgressReportingInterval = reportingInterval;
        SingleFileProgressReported += progressChanged;
        InitializeProgressHelpers();
    }

    #region PreProcess & Initialize

    public override void PreProcess()
    {
        FileSize = CopyTask.Source.Size ?? 0;
        CreateFileSafely();
        
        var chunksCount = (int)Math.Ceiling((double)FileSize / _chunkSize);
        for (var i = 0; i < chunksCount; i++)
        {
            var position = i * (long)_chunkSize;
            _chunks.Enqueue(position);
        }

        // 最后一块单独大小 = 文件大小 - 前序所有块的大小
        for (var i = 0; i < chunksCount - 1; i++)
        {
            _chunksLength.Enqueue(_chunkSize);
        }

        var lastChunkSize = (int)(FileSize - (chunksCount - 1) * _chunkSize);
        _chunksLength.Enqueue(lastChunkSize);
        
        foreach (var u in _units)
        {
            _units[u.Key] = false;
            if(!_chunks.TryDequeue(out var p) || !_chunksLength.TryDequeue(out var l))
                break;

            u.Key.Source = CopyTask.Source.Path.Absolute;
            u.Key.Target = SFilePath;
            u.Key.Position = p;
            u.Key.Length = l;
            _units[u.Key] = true;
        }
        
        ResetProgressHelpers();
    }

    private void RentBuffers(int chunkSize)
    {
        for (var i = 0; i < ParallelsCount; i++)
        {
            _buffers[i] = MemoryPool<byte>.Shared.Rent(chunkSize);
            _units.ElementAt(i).Key.Buffer = _buffers[i];
        }
    }

    protected override void InitializeProgressHelpers()
    {
        base.InitializeProgressHelpers();
        PollingTimer.Elapsed += DispatchProgressChangedEventArgs;
    }

    private void ResetProgressHelpers()
    {
        SingleTaskProgressHelper.Reset();
        SingleTaskProgressHelper.Maximum = FileSize;
    }

    #endregion

    #region Multi-file Parallel Processing
    
    private bool ChangeTask(ParallelCopierUnit unit)
    {
        if (_multiFileTasks.IsEmpty)
        {
            Debug.WriteLine("Detected multi-files parallel process completed.");
            return false;
            // TODO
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
            u.Key.ChangeChunkFunc = ChangeTask;
        }

        await Task.WhenAll(_tasks);
    }

    #endregion

    #region Processing
    
    private bool ChangeChunk(ParallelCopierUnit unit)
    {
        if (_chunks.IsEmpty)
            return false;
        
        try
        {
            _chunks.TryDequeue(out var newP);
            unit.Position = newP;
            // Debug.WriteLine($"{newP} dequeued");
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
            if (CopyTask.Status.HasFlag(ItemStatus.Error) || CopyTask.Status.HasFlag(ItemStatus.Cancelled) ||
                CopyTask.Exception != null)
                continue;

            if (CopyTask.Source.Size < _chunkSize)
            {
                _multiFileTasks.Enqueue(CopyTask);
                continue;
            }

            PollingTimer.Start();

            Resume();
            t.Status = ItemStatus.BeingProcessed;
            await Parallel.ForEachAsync(
                _units.Where(u => u.Value), 
                async (s, _) => await s.Key.ReadAndWriteChunkAsync());

            PollingTimer.Stop();
            
            t.Status = ItemStatus.Processed;
            OnCopyTaskCompleted(this, new CopyTaskCompletedEventArgs(t, t.Status, Status, CopyTaskList, CopyTaskList.IndexOf(t)));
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

    protected override void MarkAsError(Exception message)
    {
        Status = ProcessorStatus.Paused;
        
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
        
        Debug.WriteLine(message);
    }

    #endregion
}