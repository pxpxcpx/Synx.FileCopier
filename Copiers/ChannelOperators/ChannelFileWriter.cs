using System.Threading.Channels;
using Synx.Common.Collections.ProducerConsumer.Channel;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Structures;

namespace Synx.FileCopier.Copiers.ChannelOperators;

public class ChannelFileWriter : ChannelCopierOperatorBase, IChannelConsumer<BufferBlock>
{
    private bool _isFaulted;
    // public bool IsCompleted;
    
    public ChannelReader<BufferBlock> DispatcherReader { get; set; }
    public long WriterPointer { get; set; }
    public Action OnCompleted { get; set; } = delegate { };
    
    public ChannelFileWriter(){}
    public ChannelFileWriter(string target,
        IFileSystem fileSystemProvider,
        ChannelReader<BufferBlock> channelReader)
    {
        Path = target;
        FileSystemProvider = fileSystemProvider;
        DispatcherReader = channelReader;
    }
    
    public async Task WriteAsync()
    {
        await using var fs = 
            FileSystemProvider.Open(Path,
            FileMode.Create,
            FileAccess.Write,
            FileShare.None,
            IoBufferSize)!;
        await foreach (var block in DispatcherReader.ReadAllAsync())
        {
            try
            {
                // 光标移动
                fs.Seek(block.Position, SeekOrigin.Begin);
                // Slice简化
                await fs.WriteAsync(block.Data.Memory[..block.Length])
                    .AsTask()
                    .ContinueWith(_ =>
                    {
                        WriterPointer += block.Length;
                    });
                if (WriterPointer == FileSize)
                    break;
            }
            catch (TaskCanceledException ex)
            { 
                MarkAsError($"[INFO] (Replicator)FileWriter: Replication was canceled: {ex.Message}");
                break;
            }
            catch (ObjectDisposedException ex)
            {
                MarkAsError($"[ERR] (Replicator)FileWriter: Data disposed: {ex.Message}");
                break;
            }
            catch (Exception ex)
            {
                MarkAsError($"[ERR] (Replicator)FileWriter: Error while writing file: {ex.Message}");
                break;
            }
            finally
            {
                if (ProcessorStatus is not (ProcessorStatus.Cancelled or ProcessorStatus.Paused)) 
                    Semaphore.Release();
                    
                ProgressChanging(WriterPointer);
                block.RemoveReference();
            }
        }

        if (false)
        {
            // 等待落盘与数据完全写入
            Console.WriteLine("Flushing data...");
            await Task.Run(() => { fs.Flush(true); });
            Console.WriteLine("Data flushed...");
        }
        
        OnCompleted();
    }
}