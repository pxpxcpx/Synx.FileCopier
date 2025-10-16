using System.Buffers;
using Synx.Common.Abstractions;

namespace Synx.FileCopier.Copiers.ParallelCopier;

internal sealed class ParallelCopierUnit
{
    public bool IsEnabled { get; set; } = true;
    public bool IsSingleFile { get; set; } = false;
    
    public string Source { get; set; }
    public string Target { get; set; }

    public long Position { get; internal set; }
    public int Length { get; internal set; }
    public int IoBufferSize { get; internal set; }
    public IMemoryOwner<byte> Buffer { get; internal set; }
    
    public Func<ParallelCopierUnit, bool> ChangeChunkFunc { get; internal set; }
    
    public ProcessorStatus Status { get; internal set; }
    public required Action<long> ProgressChangedHandler { get; init; }
    public Action<Exception>? ErrorHandler { get; init; }
    public required SemaphoreSlim SemaphoreSlim { get; init; }
    public CancellationToken CancellationToken { get; init; }
    
    internal ParallelCopierUnit(
        string? source, string? target,
        long? position, int? chunkLength, int? ioBufferSize, IMemoryOwner<byte> buffer,
        Func<ParallelCopierUnit, bool> changeChunkFunc)
    {
        Source = source ?? string.Empty;
        Target = target ?? string.Empty;
        Position = position ?? 0;
        Length = chunkLength ?? 0;
        IoBufferSize = ioBufferSize ?? 0;
        Buffer = buffer;
        ChangeChunkFunc = changeChunkFunc;
        Status = ProcessorStatus.Ready;
    }

    internal ParallelCopierUnit(IMemoryOwner<byte> buffer, Func<ParallelCopierUnit, bool> changeChunkFunc)
        : this(null, null, 0, 0, 0, buffer, changeChunkFunc) { }
    
    public async Task ReadAndWriteChunkAsync()
    {
        ArgumentException.ThrowIfNullOrEmpty(nameof(Source));
        ArgumentException.ThrowIfNullOrEmpty(nameof(Target));
        if (!IsEnabled) return;
        
        await using var rs = new FileStream(
            Source,
            FileMode.Open, 
            FileAccess.Read, 
            FileShare.Read, 
            IoBufferSize, 
            FileOptions.Asynchronous);
        await using var ws = new FileStream(
            Target,
            FileMode.OpenOrCreate, 
            FileAccess.Write, 
            FileShare.Write, 
            IoBufferSize, 
            FileOptions.Asynchronous);

        do
        {
            await SemaphoreSlim.WaitAsync(CancellationToken);

            var bytesRead = 0;
            while (bytesRead < Length)
            {
                try
                {
                    if (!IsSingleFile)
                    {
                        ws.Seek(Position, SeekOrigin.Begin);
                        rs.Seek(Position, SeekOrigin.Begin);
                    }

                    bytesRead += await rs.ReadAsync(Buffer.Memory, CancellationToken);
                    await ws.WriteAsync(Buffer.Memory[..Length], CancellationToken);
                    ProgressChangedHandler?.Invoke(Length);
                }
                catch (Exception ex)
                {
                    ErrorHandler?.Invoke(ex);
                    break;
                }
            }

            if (Status.HasFlag(ProcessorStatus.Paused) || Status.HasFlag(ProcessorStatus.Cancelled) ||
                Status.HasFlag(ProcessorStatus.Error))
                break;

            SemaphoreSlim.Release();
        } while (ChangeChunkFunc.Invoke(this) && IsEnabled);
    }
}