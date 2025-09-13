using Synx.Common;
using Synx.Common.FileSystem.Structures;
using Synx.Common.Progressing.Abstractions;
using Synx.FileCopier.Abstractions;

namespace Synx.FileCopier.TaskList;

public record CopyTask : ICopyTask
{
    public SingleFile Source { get; init; }
    public SingleFile Target { get; init; }

    public ItemStatus Status { get; set; }
    public Exception? Exception { get; set; }

    public int IoBufferSize { get; set; } = Definition.DefaultIoBufferSize;
    public int BlockBufferSize { get; set; } = Definition.DefaultBlockBufferSize;
    public int BufferSize { get; set; } = Definition.DefaultBufferSize;
    public double Progress { get; set; }

    public CopyTask(SingleFile source, SingleFile target,
        int ioBufferSize, int blockBufferSize, int bufferSize)
    {
        Source = source;
        Target = target;
        IoBufferSize = ioBufferSize;
        BlockBufferSize = blockBufferSize;
        BufferSize = bufferSize;
    }
    
    public void ResetStatus()
    {
        Progress = 0;
        Status = ItemStatus.Ready;
        Exception = null;
    }
}