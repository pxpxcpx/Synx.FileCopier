using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;
using Synx.Common.Abstractions;
using Synx.Common.ComponentModel.ProducerConsumer.Channel;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Structures;

namespace Synx.FileCopier.Copiers.ChannelOperators;

public sealed class ChannelFileReader : ChannelCopierOperatorBase, IChannelProducer<BufferBlock>
{
    public ChannelWriter<BufferBlock> DispatcherWriter { get; set; }
    public long ReaderPointer { get; set; }

    public ChannelFileReader(){}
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
            FileShare.Read,
            IoBufferSize)!;
        
        // 一个文件只申请一次内存
        var buffer = BufferPool.Rent(BlockBufferSize);
        
        while (true)
        {
            await Semaphore.WaitAsync();
            BufferBlock task;
            
            try
            {
                var bytesRead = await fs.ReadAsync(buffer.Memory, CancellationToken);
                if (bytesRead == 0 ) break;

                task = new BufferBlock(buffer, ReaderPointer, bytesRead);
                ReaderPointer += bytesRead;

                ProgressChanged(ReaderPointer);
                // Console.WriteLine($"Read {bytesRead} bytes");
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
    }
}