using System.Security.Cryptography;
using Synx.Common.Abstractions;
using Synx.FileCopier.Verifier;

namespace Synx.FileCopier.Models.CopyTask;

/// <summary>
/// 复制任务列表
/// </summary>
/// <typeparam name="TSingleTask"></typeparam>
public class CopyTaskList<TSingleTask> : List<TSingleTask>, ICopyTaskList<TSingleTask>
    where TSingleTask : ICopyTask
{
    public Guid Guid { get; set; }

    public int BreakPoint { get; set; }
    public long TotalSize { get; set; }
    public double Progress { get; set; }
    
    public int IoBufferSize { get; set; }
    public int TotalBufferSize { get; set; }
    public int ParallelsCount { get; set; }
    
    public VerifyMethod VerifyMethod { get; set; }
    public HashAlgorithm? EncryptGenerator { get; set; }

    public CopyTaskList(VerifyMethod verifyMethod, HashAlgorithm? encryptGenerator = null)
    {
        VerifyMethod = verifyMethod;
        EncryptGenerator = encryptGenerator;
    }

    public CopyTaskList()
    {
        BreakPoint = 0;
        TotalSize = 0;
        Progress = 0.00;
        VerifyMethod = VerifyMethod.Disabled;
    }

    public void AddTask(TSingleTask task) => Add(task);

    public void RemoveTask(TSingleTask task) => Remove(task);

    public List<TSingleTask> GetFailedTasks() => this.Where(t => t.Status.HasFlag(ItemStatus.Error)).ToList();

    public void Reset()
    {
        throw new NotImplementedException();
    }
}