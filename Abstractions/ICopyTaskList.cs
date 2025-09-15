using System.Security.Cryptography;
using Synx.Common.Verification.Abstractions;

namespace Synx.FileCopier.Abstractions;

public interface ICopyTaskList<in TSingleTask> where TSingleTask : ICopyTask
{
    public Guid Guid { get; set; }

    public int BreakPoint { get; set; }
    public long TotalSize { get; set; }
    public double Progress { get; set; }

    public VerifyMethod VerifyMethod { get; set; }
    public HashAlgorithm? EncryptGenerator { get; set; }
    
    public void AddTask(TSingleTask task);
    
    public void RemoveTask(TSingleTask task);

    public void Reset();
}