using Synx.Common.Progressing.Abstractions;
using Synx.FileCopier.Abstractions;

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