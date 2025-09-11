using System.Buffers;
using System.Diagnostics;
using System.Threading.Channels;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.Common.Models.ProducerConsumer.Channel;
using Synx.Common.Progress.Enums;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Structures;

namespace Synx.FileCopier.Copiers.ChannelOperators;

public sealed class ChannelFileReader : ChannelCopierOperatorBase, IChannelProducer<BufferBlock>
{
    private bool _isFaulted;
    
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
        while (true)
        {
            await Semaphore.WaitAsync();
            var buffer = BufferPool.Rent(BlockBufferSize);
            BufferBlock task;
            try
            {
                int bytesRead = await fs.ReadAsync(buffer.Memory, CancellationToken);
                if (bytesRead == 0 || _isFaulted) break;

                task = new BufferBlock
                {
                    Data = buffer,
                    Position = ReaderPointer,
                    Length = bytesRead
                };
                ReaderPointer += bytesRead;

                ProgressChanging(ReaderPointer);
                // Console.WriteLine($"Read {bytesRead} bytes");
            }
            catch (TaskCanceledException ex)
            {
                _isFaulted = true;
                ProcessorStatus = ProcessorStatus.Paused;
                Debug.WriteLine($"[INFO] (Replicator)FileReader: Replication was canceled: {ex.Message}");
                break;
            }
            catch (Exception ex)
            {
                _isFaulted = true;
                ProcessorStatus = ProcessorStatus.Paused;
                Debug.WriteLine($"[ERR] (Replicator)FileReader: Error while reading file: {ex.Message}");
                break;
            }
            await DispatcherWriter.WriteAsync(task);
        }
    }
}