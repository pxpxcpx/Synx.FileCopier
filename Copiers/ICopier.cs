using Synx.FileCopier.Models;

namespace Synx.FileCopier.Copiers;

public interface ICopier
{
    public ICopyTask CopyTask { get; }
        
    public void PreProcess();
        
    public Task ProcessAsync();
        
    public void Cancel();
    
    public void Pause();
        
    public void Resume();
}