using System.Buffers;
using System.Diagnostics;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.Common.Models.ProducerConsumer;
using Synx.Common.Progress.Enums;

namespace Synx.FileCopier.Abstractions;

public abstract class ChannelCopierOperatorBase : IPcmOperator
{
    public required IFileSystem FileSystemProvider { get; init; }
    public required string Path { get; set; }
    public long FileSize { get; set; }
    
    protected internal MemoryPool<byte> BufferPool { get; set; }
    public required int IoBufferSize { get; set; }
    public required int BlockBufferSize { get; set; }

    public required SemaphoreSlim Semaphore { get; init; }
    public CancellationToken CancellationToken { get; set; }

    
    // TODO：更好的进度汇报方式
    public ProcessorStatus ProcessorStatus { get; set; } = ProcessorStatus.Ready;
    public Action<long> ProgressChanging { get; set; } = delegate { };
    public Action MarkAsErrorAction { get; set; } = delegate { };
    

    protected ChannelCopierOperatorBase(){}
    
    protected void MarkAsError(string message)
    {
        ProcessorStatus = ProcessorStatus.Paused;
        Debug.WriteLine(message);
    }
}