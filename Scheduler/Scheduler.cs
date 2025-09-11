using System.Diagnostics;
using Synx.Common;
using Synx.Common.FileSystem.Structures;
using Synx.FileCopier.Abstractions;

namespace Synx.FileCopier.Scheduler;

/// <summary>
/// Scheduler: utility class
/// 复制任务生成与调度器
/// 用于填充TaskList的性能相关数据，分配任务等
/// 一个Scheduler实例对应一个<see cref="ICopyTask"/>实例
/// </summary>
public sealed class Scheduler<TList, TSingleTask> 
    where TList : List<TSingleTask>, ICopyTaskList<TSingleTask>, new()
    where TSingleTask: ICopyTask, new()
{
    /// <summary>
    /// 结果
    /// </summary>
    private readonly TList _result = new();
    
    /// <summary>
    /// （平铺的）所有任务列表
    /// </summary>
    public TList TaskList { get; private set; }
    
    /// <summary>
    /// （根据线程数分配后的）任务列表列表
    /// </summary>
    public IEnumerable<TList> TaskLists { get; private set; }
    
    /// <summary>
    /// 作为输入
    /// 源 与 目标的键值对
    /// </summary>
    public Dictionary<CPath, CPath> SourceTargetPair { get; init; }
    
    /// <summary>
    /// 文件的总大小
    /// </summary>
    public long TotalSize { get; private set; }

    /// <summary>
    /// 获取缓冲区的函数
    /// 默认为内建的<see cref="CalculateBufferSize"/>
    /// 要求返回依次为(int) ioBufferSize, (int) blockBufferSize, (int) totalBufferSize
    /// </summary>
    public Func<long, bool, (int, int, int)> CalculateBufferSizeFunc { get; init; } = CalculateBufferSize;
    
    /// <summary>
    /// 全局共享的最大缓冲区容量；
    /// 可用于控制一个块的大小以及单个复制器的大小，单位MiB
    /// <see cref="Definition.DefaultBufferSize"/>
    /// </summary>
    public long MaxBufferSize { get; set; }
    
    /// <summary>
    /// 启用多线程
    /// </summary>
    public bool EnableMultiThread { get; set; }
    
    /// <summary>
    /// 多线程启用时分配的线程数量，将影响到单个复制器的容量
    /// </summary>
    public int ThreadCount { get; set; }
    
    public Scheduler(Dictionary<CPath, CPath> sourceTargetPair,
                     long maxBufferSize = Definition.DefaultBufferSize, 
                     bool enableMultiThread = true,
                     int threadCount = 1)
    {
        TaskList = new TList();
        TaskLists = [];
        MaxBufferSize = maxBufferSize;
        SourceTargetPair = sourceTargetPair;
        EnableMultiThread = enableMultiThread;
        ThreadCount = threadCount;
    }

    /// <summary>
    /// 提供4KiB的基础缓冲区
    /// 可以作为<see cref="CalculateBufferSizeFunc"/>委托的实现
    /// </summary>
    /// <param name="ignored">文件大小，将被忽略</param>
    /// <param name="isIoEqualsToBlock">控制IO是否与Block缓冲区等大，将被忽略</param>
    /// <returns></returns>
    public static (int, int, int) Default4KBufferSize(long? ignored = 0, bool? isIoEqualsToBlock = false) 
        => (4096, 4096, 4096);
    
    /// <summary>
    /// 提供固定的缓冲区大小
    /// 可以作为<see cref="CalculateBufferSizeFunc"/>委托的实现
    /// </summary>
    /// <remarks>
    /// 三个缓冲区将会等大
    /// </remarks>
    /// <param name="bufferSize">固定的缓冲区大小</param>
    /// <param name="isIoEqualsToBlock">控制IO是否与Block缓冲区等大，将被忽略</param>
    /// <returns></returns>
    public static (int, int, int) BufferSize(long bufferSize, bool? isIoEqualsToBlock = false)
        => ((int, int, int))(bufferSize, bufferSize, bufferSize);
    
    /// <summary>
    /// 用于计算文件在复制过程中所需要的缓冲区大小
    /// 作为<see cref="CalculateBufferSizeFunc"/>委托的默认实现
    /// 函数在初期增长明显，在后段增长速度愈发减缓，能做到在常用区间内的高动态调整，在大文件时保持较慢速度的增长但不会过量
    /// <para>
    /// 预处理:
    /// 0 - 1MiB大小的文件均不适用于函数计算缓冲大小，将返回预设的缓冲区大小
    /// </para>
    /// <para>
    /// sizeMagnitude(private variable): 文件大小的量级
    /// 使用 <c>Log2(Log2(fileSize))</c> 计算之后对齐2的幂次，能表示文件大小所需要缓冲区的量级，作为系数备用
    /// 对齐后必然是整数
    /// </para>
    /// <para>
    /// IOBufferSize: 用于文件流的单词读写缓冲区大小
    /// 使用 <c>Log2(Sqrt(fileSize)) * sizeMagnitude
    /// = Log2(Sqrt(fileSize)) * Log2(Log2(fileSize))</c>
    /// 计算之后对齐2的幂次，作为IO缓冲区大小，
    /// </para>
    /// <para>
    /// BlockBufferSize: 用于作为Channel传输的块大小
    /// <c>IOBufferSize * sizeMagnitude
    /// = Log2(Sqrt(fileSize)) * Log2(Log2(fileSize)) ^ 2</c>
    /// </para>
    /// <para>
    /// TotalBufferSize: 单个复制器(文件)总缓冲区大小
    /// 需要时Block缓冲区的整数倍以便于创建<see cref="Semaphore"/>与Channel
    /// <c>BlockBufferSize * sizeMagnitude / 8
    /// = Log2(Sqrt(fileSize)) * Log2(Log2(fileSize)) ^ 3 / 8</c>
    /// </para>
    /// </summary>
    /// <param name="fileSize">文件大小</param>
    /// <param name="isIoEqualsToBlock">控制IO是否与Block缓冲区等大，即是否一次性写满Block</param>
    /// <returns>
    /// Item1: IOBufferSize
    /// Item2: BlockBufferSize
    /// Item3: TotalBufferSize
    /// 从小到大排列
    /// </returns>
    /// <example>
    /// <list type="bullet|number|table">
    /// <listheader>
    /// <term>fileSize</term><description>returns (io, block, total)</description>
    /// </listheader>
    /// <item><term>0B</term><description>0B, 0B, 0B</description></item>
    /// <item><term>1KiB</term><description>4KiB, 4KiB, 4KiB</description></item>
    /// <item><term>4MiB</term><description>32KiB, 512KiB, 1MiB</description></item>
    /// <item><term>16MiB</term><description>128KiB, 4MiB, 16MiB</description></item>
    /// <item><term>64MiB</term><description>256KiB, 8MiB, 32MiB</description></item>
    /// <item><term>256MiB</term><description>512KiB, 512KiB, 64MiB</description></item>
    /// <item><term>1GiB</term><description>1MiB, 32MiB, 128MiB</description></item>
    /// <item><term>16GiB</term><description>4MiB, 128MiB, 512MiB</description></item>
    /// </list>
    /// </example>
    public static (int, int, int) CalculateBufferSize(long fileSize, bool isIoEqualsToBlock = false)
    {
        switch (fileSize)
        {
            // 0 Byte : 0, 0, 0
            case <= 0:
                return (0, 0, 0);
            // < 4 KiB : 4KiB, 4KiB, 4KiB
            case < 4 * Definition.KiB:
                return (Definition.FileSystemBlockSize, Definition.FileSystemBlockSize, Definition.FileSystemBlockSize);
            // 4 KiB - 64 KiB : 4KiB, 32KiB, 64KiB
            case < 64 * Definition.KiB:
                return (Definition.FileSystemBlockSize, 8 * Definition.FileSystemBlockSize, 64 * Definition.FileSystemBlockSize);
            // 64 KiB - 1 MiB : 16KiB, 64KiB, 512KiB
            case < Definition.MiB:
                return (4 * Definition.FileSystemBlockSize, 16 * Definition.FileSystemBlockSize, 128 * Definition.FileSystemBlockSize);
            // 大型文件 (>64GiB) : 64MiB, 256MiB, 1GiB
            case > 64 * Definition.GiB:
                return (64 * Definition.MiB, 256 * Definition.MiB, (int)Definition.GiB);
        }
        
        var sizeMagnitude = Math.Pow(2, Math.Round(Math.Log2(Math.Log2(fileSize))));
        if (sizeMagnitude > int.MaxValue) sizeMagnitude = (int)Definition.GiB;
        var ioBufferSize = Math.Pow(2, Math.Round(Math.Log2(Math.Sqrt(fileSize)))) * sizeMagnitude;
        var blockBufferSize = ioBufferSize * sizeMagnitude;
        var totalBufferSize = blockBufferSize * sizeMagnitude / 8;

        // IO/Block缓冲区等大
        if (isIoEqualsToBlock) 
            ioBufferSize = (int)blockBufferSize;
        
        return ((int)ioBufferSize, (int)blockBufferSize, (int)totalBufferSize);
    }
    
    /// <summary>
    /// 根据参数生成任务列表
    /// </summary>
    /// <returns>生成的任务列表</returns>
    public TList GenerateTaskList()
    {
        if (!SourceTargetPair.Any())
        {
            Debug.WriteLine("[WARN] Scheduler: Source is empty.");
            Debug.WriteLine("[WARN] Check if SourceTargetPair is empty or not.");
            throw new InvalidOperationException("SourceTargetPair is empty.");
        }
        
        foreach (var cp in SourceTargetPair)
        {
            var sourcePath = cp.Key;
            var targetPath = cp.Value;
            SingleFile sf = new SingleFile(sourcePath);
            SingleFile tf = new SingleFile(targetPath);

            // 尝试获取信息
            try
            {
                sf.Refresh();
            }
            catch (Exception ex)
            {
                Debug.WriteLine($"[ERR] Scheduler: Error when refreshing source file info: {ex.Message}.");
                continue;
            }

            try
            {
                tf.Path.Sync();
            }
            catch (Exception ex)
            {
                Debug.WriteLine($"[ERR] Scheduler: Error when syncing the file path: {ex.Message}.");
            }

            // 文件不存在
            if (!sf.IsExists)
            {
                Debug.WriteLine($"[ERR] Scheduler: File {sourcePath} does not exist, skipped.");
                continue;
            }
            // 获取缓冲区
            var bufferSize = CalculateBufferSizeFunc(sf.Size ?? 0, false);
            // 新建并添加任务
            var t = new TSingleTask()
            {
                Source = sf, Target = tf,
                // TODO
                // BufferSize = bufferSize.Item3, BlockBufferSize = bufferSize.Item2, IoBufferSize = bufferSize.Item1,
                // Progress = 0, 
                IsCompleted = false, IsUserCanceled = false, IsFaulted = false, IsReady = true,
            };
            t.ResetStatus();
            _result.Add(t);
            
            TotalSize += sf.Size ?? 0;
        }
        
        _result.TotalSize = TotalSize;
        _result.Guid = Guid.NewGuid();
        TaskList = _result;
        
        return _result;
    }

    /// <summary>
    /// 为多线程（多<see cref="ICopier"/>）重新分配任务
    /// 将任务平均分配至各个线程
    /// </summary>
    /// <returns>经过分配的任务列表，每一个List对应一个线程</returns>
    public IEnumerable<TList> ScheduleTask()
    {
        // 非法输入或未启用多线程时，返回单个任务列表
        if (ThreadCount <= 0 || ThreadCount >= Environment.ProcessorCount || !EnableMultiThread)
        {
            ThreadCount = 1;
            return TaskLists = [TaskList];
        }
        if (ThreadCount >= TaskList.Count)
        {
            ThreadCount = TaskList.Count;
        }
        
        var listScheduled = new TList[ThreadCount];
        var ordered = TaskList.OrderBy(x => x.Source.Size);
        
        for(int i = 0; i < ThreadCount; i++)
        {
            var subList = new TList
            {
                Guid = Guid.NewGuid()
            };
            listScheduled[i] = subList;
        }
        var current = 0;
        foreach (var singleTask in ordered)
        {
            if (current == ThreadCount) current = 0;
            listScheduled[current].AddTask(singleTask);
            current++;
        }

        return listScheduled;
    }
}