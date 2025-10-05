using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using Synx.Common.Abstractions;
using Synx.FileCopier.Models;

namespace Synx.FileCopier.Copiers.ParallelCopier;

public sealed class ParallelCopier : ICopier<ICopyTask, ICopyTaskList<ICopyTask>>
{
    #region Task Info

    public ICopyTask CopyTask { get; private set; }
    public CopyTaskList<ICopyTask> CopyTaskList { get; init; }

    #endregion

    #region Copier Units Properties

    public readonly int ParallelsCount;
    private readonly IMemoryOwner<byte>[] _buffers;
    private readonly List<ParallelCopierUnit> _units = new();
    
    public int ChunksCount;
    private ConcurrentQueue<long> _chunks;
    
    private List<Task> _tasks = new();

    #endregion

    #region Status & Progress Controlling

    public ProcessorStatus Status { get; set; }
    private readonly CancellationTokenSource _cancellationTokenSource;

    #endregion

    public ParallelCopier(
        CopyTaskList<ICopyTask> copyTaskList,
        int parallelsCount,
        CancellationTokenSource? cancellationTokenSource = null, 
        bool flushAfterWrite = false)
    {
        CopyTaskList = copyTaskList;
        
        _cancellationTokenSource =  cancellationTokenSource ?? new CancellationTokenSource();
        
        ParallelsCount = parallelsCount;
        _buffers = new IMemoryOwner<byte>[parallelsCount];
        for (var i = 0; i < ParallelsCount; i++)
        {
            var cu = new ParallelCopierUnit(_buffers[i], ChangeChunk)
            {
                CancellationToken = _cancellationTokenSource.Token,
                ErrorHandler = MarkAsError
            };
            _units.Add(cu);
            _tasks.Add(cu.ReadAndWriteChunkAsync());
        }
    }
    
    public void PreProcess()
    {
        var size = CopyTask.Source.Size ?? 0;
        long position = 0;
        
        foreach(var u in _units)
        {
            u.Source = CopyTask.Source.Path.Absolute;
            u.Target = CopyTask.Target.Path.Absolute;
        }
        
        var chunkSize = (int)Math.Ceiling((double)size / ParallelsCount);
        var lastChunkSize = (int)(chunkSize - (chunkSize * ParallelsCount + size));
        for (var i = 0; i < ParallelsCount - 1; i++)
        {
            position = i * ParallelsCount;
            _chunks.Enqueue(position);
            _units[i].Position = position;
            _units[i].Length = chunkSize;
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

    public async Task ProcessAsync()
    {
        foreach (var t in CopyTaskList)
        {
            Status = ProcessorStatus.Ready;
            CopyTask = t;
            PreProcess();
            if (CopyTask.Status.HasFlag(ItemStatus.Error) || CopyTask.Status.HasFlag(ItemStatus.Cancelled) || CopyTask.Exception != null)
                continue;
            
            Status = ProcessorStatus.Processing;
            t.Status = ItemStatus.BeingProcessed;
            await Task.WhenAll(_tasks);
            t.Status = ItemStatus.Processed;
            
            Status = ProcessorStatus.Ready;
        }
    }

    public void Cancel()
    {
        throw new NotImplementedException();
    }

    public void Pause()
    {
        throw new NotImplementedException();
    }

    public void Resume()
    {
        throw new NotImplementedException();
    }

    #region Utils

    private void SetStatus(ProcessorStatus status)
    {
        Console.Write($"ProcessorStatus: {Enum.GetName(typeof(ProcessorStatus), Status)}");
        Status = status;

        Console.Write($" -> {Enum.GetName(typeof(ProcessorStatus), Status)}\n\n");
    }
    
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
        // Console.WriteLine($"Change position to {Position}");
        return true;
    }
    
    private void MarkAsError(Exception message)
    {
        Status = ProcessorStatus.Paused;
        
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
        
        Debug.WriteLine(message);
    }

    #endregion
}