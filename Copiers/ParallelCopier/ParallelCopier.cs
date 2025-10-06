using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Synx.Common.Abstractions;
using Synx.FileCopier.Models;
using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Copiers.ParallelCopier;

public sealed class ParallelCopier : CopierBase<ICopyTask, CopyTaskList<ICopyTask>>
{
    #region Copier Units Properties

    public long TotalBufferSize { get; init; }
    public int IoBufferSize { get; init; }
    public int ParallelsCount { get; init; }
    private int _chunkSize;
    
    private readonly IMemoryOwner<byte>[] _buffers;
    private readonly List<ParallelCopierUnit> _units = new();
    private readonly ConcurrentQueue<long> _chunks = new();
    private readonly List<Task> _tasks = new();

    private readonly SemaphoreSlim _semaphore;

    private ConcurrentQueue<ICopyTask> _multiFileTasks = new();

    #endregion

    public ParallelCopier(
        CopyTaskList<ICopyTask> copyTaskList,
        int parallelsCount,
        CancellationTokenSource? cancellationTokenSource = null, 
        bool flushAfterWrite = false)
    :base(copyTaskList, cancellationTokenSource, flushAfterWrite)
    {
        ParallelsCount = parallelsCount;
        _buffers = new IMemoryOwner<byte>[parallelsCount];
        _chunkSize = (int)Math.Ceiling((double)TotalBufferSize / ParallelsCount);
        _semaphore = new SemaphoreSlim(parallelsCount, parallelsCount);
        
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
            _tasks.Add(cu.ReadAndWriteChunkAsync());
        }
    }

    #region PreProcess & Initialize

    public override void PreProcess()
    {
        var size = CopyTask.Source.Size ?? 0;
        long position = 0;
        
        foreach(var u in _units)
        {
            u.Source = CopyTask.Source.Path.Absolute;
            u.Target = CopyTask.Target.Path.Absolute;
        }
        
        var lastChunkSize = (int)(_chunkSize - (_chunkSize * ParallelsCount + size));
        for (var i = 0; i < ParallelsCount - 1; i++)
        {
            position = i * ParallelsCount;
            _chunks.Enqueue(position);
            _units[i].Position = position;
            _units[i].Length = _chunkSize;
        }
        _chunks.Enqueue(position + lastChunkSize);
        _units[^1].Position = position;
        _units[^1].Length = lastChunkSize;
    }

    private void RentBuffers(int chunkSize)
    {
        for (var i = 0; i < ParallelsCount; i++)
        {
            _buffers[i] = MemoryPool<byte>.Shared.Rent(chunkSize);
        }
    }

    #endregion

    #region Multi-file Parallel Processing

    private async Task ProcessMultiFileAsync()
    {
        foreach (var u in _units)
        {
            u.ChangeChunkFunc = ChangeTask;
        }

        await Task.WhenAll(_tasks);
    }

    #endregion

    #region Process Control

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
            
            Resume();
            t.Status = ItemStatus.BeingProcessed;
            await Task.WhenAll(_tasks);
            t.Status = ItemStatus.Processed;
            
            SetStatus(ProcessorStatus.Ready);
        }

        await ProcessMultiFileAsync();
    }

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

    protected override void MarkAsError(Exception message)
    {
        Status = ProcessorStatus.Paused;
        
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
        
        Debug.WriteLine(message);
    }

    #endregion
}