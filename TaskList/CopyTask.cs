using Synx.Common;
using Synx.Common.Abstractions;
using Synx.Common.ComponentModel;
using Synx.Common.IO;
using Synx.FileCopier.Abstractions;

namespace Synx.FileCopier.TaskList;

public record CopyTask : ICopyTask, IFactory<CopyTask>
{
    public LocalFile Source { get; init; }
    public LocalFile Target { get; init; }

    public ItemStatus Status { get; set; }
    public Exception? Exception { get; set; }

    public int IoBufferSize { get; set; } = Definition.DefaultIoBufferSize;
    public int BlockBufferSize { get; set; } = Definition.DefaultBlockBufferSize;
    public int TotalBufferSize { get; set; } = Definition.DefaultBufferSize;
    public double Progress { get; set; }
    
    public CopyTask(LocalFile source, LocalFile target,
        int ioBufferSize, int blockBufferSize, int totalBufferSize)
    {
        Source = source;
        Target = target;
        IoBufferSize = ioBufferSize;
        BlockBufferSize = blockBufferSize;
        TotalBufferSize = totalBufferSize;
    }
    
    public void ResetStatus()
    {
        Progress = 0;
        Status = ItemStatus.Ready;
        Exception = null;
    }

    /// <summary>
    /// 创建新的<see cref="CopyTask"/>
    /// </summary>
    /// <param name="parameters">
    /// 共5个，按顺序/类型/名称：
    /// 1. <see cref="LocalFile"/> source
    /// 2. <see cref="LocalFile"/> target
    /// 3. <see cref="int"/> ioBufferSize
    /// 4. <see cref="int"/> blockBufferSize
    /// 5. <see cref="int"/> bufferSize
    /// </param>
    /// <returns></returns>
    /// <exception cref="ArgumentException">参数错误</exception>
    public static CopyTask Create(params object[]? parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);

        if (parameters[0] is not LocalFile source ||
            parameters[1] is not LocalFile target ||
            parameters[2] is not int ioBufferSize ||
            parameters[3] is not int blockBufferSize ||
            parameters[4] is not int bufferSize)
            throw new ArgumentException("Invalid parameter types for creating CopyTask.");

        return new CopyTask(
            source,
            target,
            ioBufferSize,
            blockBufferSize,
            bufferSize);
    }
}