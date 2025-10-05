using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Copiers;

public interface ICopier<out TSingle, out TList>
    where TSingle : ICopyTask
    where TList : ICopyTaskList<TSingle>
{
    public TSingle CopyTask { get; }
    
    public TList CopyTaskList { get; }
        
    public void PreProcess();
        
    public Task ProcessAsync();
        
    public void Cancel();
    
    public void Pause();
        
    public void Resume();
}