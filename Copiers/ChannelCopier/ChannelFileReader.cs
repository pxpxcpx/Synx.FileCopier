using System.Buffers;
using System.Threading.Channels;
using Synx.Common.Abstractions;
using Synx.Common.ComponentModel.ProducerConsumer.Channel;
using Synx.FileCopier.Models;
using Synx.FileCopier.Models.Buffering;

namespace Synx.FileCopier.Copiers.ChannelCopier;

public sealed class ChannelFileReader : ChannelCopierUnitBase, IChannelProducer<BufferBlock>
{
    public ChannelWriter<BufferBlock> DispatcherWriter { get; set; }
    public long ReaderPointer { get; set; }

    public ChannelFileReader()
    {
    }

    public ChannelFileReader(string source,
        IFileSystem fileSystemProvider,
        ChannelWriter<BufferBlock> channelWriter,
        MemoryPool<byte> bufferPool)
    {
        Path = source;
        FileSystemProvider = fileSystemProvider;
        DispatcherWriter = channelWriter;
        BufferPool = bufferPool;
    }

    public async Task ReadAsync()
    {
        await using var fs =
            FileSystemProvider.Open(Path,
                FileMode.Open,
                FileAccess.Read,
                FileShare.None,
                IoBufferSize,
                FileOptions.Asynchronous | FileOptions.SequentialScan)!;

        // 一个文件只申请一次内存
        var blockCount = TotalBufferSize / BlockBufferSize;
        var buffers = new IMemoryOwner<byte>[blockCount];
        var currentBufferIndex = 0;
        for (var i = 0; i < buffers.Length; i++)
        {
            buffers[i] = BufferPool.Rent(BlockBufferSize);
        }

        while (true)
        {
            await Semaphore.WaitAsync();
            BufferBlock task;

            try
            {
                var buffer = buffers[currentBufferIndex];
                currentBufferIndex = (currentBufferIndex + 1) % blockCount;

                var bytesRead = await fs.ReadAsync(buffer.Memory);
                if (bytesRead == 0)
                    break;

                task = new BufferBlock(buffer, ReaderPointer, bytesRead);
                ReaderPointer += bytesRead;
            }
            catch (TaskCanceledException ex)
            {
                MarkAsError($"[INFO] (Replicator)FileReader: Replication was canceled: {ex.Message}");
                break;
            }
            catch (Exception ex)
            {
                MarkAsError($"[ERR] (Replicator)FileReader: Error while reading file: {ex.Message}");
                break;
            }
            
            await DispatcherWriter.WriteAsync(task);
        }

        foreach (var buffer in buffers)
        {
            buffer.Dispose();
        }
    }
}