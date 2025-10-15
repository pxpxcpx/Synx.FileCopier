using System.Threading.Channels;
using Synx.Common.Abstractions;
using Synx.Common.Patterns.ProducerConsumer.Channel;
using Synx.FileCopier.Models.Buffering;

namespace Synx.FileCopier.Copiers.ChannelCopier;

public sealed class ChannelFileWriter : ChannelCopierUnitBase, IChannelConsumer<BufferBlock>
{
    public long WriterPointer { get; private set; }
    public required bool FlushAfterWrite = false;
    // public bool IsCompleted;
    public ChannelReader<BufferBlock> DispatcherReader { get; set; }
    public Action<long> ProgressChanged { get; set; }
    public Action CompletedAction { get; set; } = delegate { };
    
    internal ChannelFileWriter(){}
    public ChannelFileWriter(
        string target, IFileSystem fileSystemProvider, ChannelReader<BufferBlock> channelReader, Action<long> progressChanged)
    {
        Path = target;
        FileSystemProvider = fileSystemProvider;
        DispatcherReader = channelReader;
        ProgressChanged = progressChanged;
    }
    
    public async Task WriteAsync()
    {
        await using var fs = 
            FileSystemProvider.Open(Path,
            FileMode.Create,
            FileAccess.Write,
            FileShare.None,
            IoBufferSize,
            FileOptions.Asynchronous | FileOptions.SequentialScan)!;
        await foreach (var block in DispatcherReader.ReadAllAsync())
        {
            try
            {
                var length = block.Length;
                fs.Seek(block.Position, SeekOrigin.Begin);
                await fs.WriteAsync(block.Data.Memory[..length]);
                WriterPointer += length;
                ProgressChanged?.Invoke(length);
                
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