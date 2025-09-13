using System.Threading.Channels;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.Common.Models.ProducerConsumer.Channel;
using Synx.Common.Progress.Enums;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.Structures;

namespace Synx.FileCopier.Copiers.ChannelOperators;

public sealed class ChannelFileWriter : ChannelCopierOperatorBase, IChannelConsumer<BufferBlock>
{
    private bool _isFaulted;
    private long _writerPointer;
    public required bool FlushAfterWrite = false;
    // public bool IsCompleted;
    public ChannelReader<BufferBlock> DispatcherReader { get; set; }
    public Action CompletedAction { get; set; } = delegate { };
    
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
                        _writerPointer += block.Length;
                    });
                if (_writerPointer == FileSize)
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
                    
                ProgressChanged(_writerPointer);
                block.RemoveReference();
            }
        }
        
        // 等待落盘与数据完全写入
        if (FlushAfterWrite)
        {
            Console.WriteLine("Flushing data...");
            await Task.Run(() => { fs.Flush(true); });
            Console.WriteLine("Data flushed...");
        }
        
        // 所有写入完成
        CompletedAction();
    }
}