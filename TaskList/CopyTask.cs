using Synx.Common;
using Synx.Common.FileSystem.Structures;
using Synx.FileCopier.Abstractions;

namespace Synx.FileCopier.TaskList;

public record CopyTask : ICopyTask
{
    public SingleFile Source { get; init; }
    public SingleFile Target { get; init; }

    public bool IsCompleted { get; set; }
    public bool IsCanceled { get; set; }
    public bool IsUserCanceled { get; set; }
    public bool IsFaulted { get; set; }
    public Exception? Exception { get; set; }
    public bool IsReady { get; set; }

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
        IsCompleted = false;
        IsCanceled = false;
        IsUserCanceled = false;
        IsFaulted = false;
        IsReady = true;
        Exception = null;
    }
}