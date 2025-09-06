using Synx.Common.FileSystem.Structures;

namespace Synx.FileCopier.Abstractions;

public interface ICopyTask
{
    SingleFile Source { get; init; }
    
    SingleFile Target { get; init; }
            
    bool IsCompleted { get; set; }
        
    bool IsCanceled { get; set; }
    
    bool IsUserCanceled { get; set; }
        
    bool IsFaulted { get; set; }
    
    double Progress { get; set; }
    
    Exception? Exception { get; set; }
    
    bool IsReady { get; set; }

    void ResetStatus();
}