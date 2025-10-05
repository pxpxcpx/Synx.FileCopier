using Synx.Common.Abstractions;
using Synx.FileCopier.Models;
using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Events;

public class CopyTaskCompletedEventArgs(ICopyTask completedCopyTask, 
    ItemStatus status, 
    ProcessorStatus currentProcessorStatus, 
    ICopyTaskList<ICopyTask> copyTaskList, 
    int index)
    : EventArgs
{
    public readonly ICopyTask CompletedCopyTask = completedCopyTask;
    
    public readonly ItemStatus Status = status;
    
    public readonly ProcessorStatus CurrentProcessorStatus = currentProcessorStatus;
    
    public readonly ICopyTaskList<ICopyTask> CopyTaskList = copyTaskList;

    public readonly int Index = index;
}