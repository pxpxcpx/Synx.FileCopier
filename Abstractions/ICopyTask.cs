using Synx.Common.FileSystem.Structures;
using Synx.Common.Progressing.Abstractions;

namespace Synx.FileCopier.Abstractions;

public interface ICopyTask
{
    SingleFile Source { get; init; }
    
    SingleFile Target { get; init; }
            
    ItemStatus Status { get; set; }
    
    int IoBufferSize { get; set; }
    int BlockBufferSize { get; set; }
    int BufferSize { get; set; }
    
    double Progress { get; set; }
    
    Exception? Exception { get; set; }

    void ResetStatus();
}