using Synx.Common.Abstractions;
using Synx.Common.ComponentModel;
using Synx.Common.IO;

namespace Synx.FileCopier.Abstractions;

public interface ICopyTask
{
    LocalFile Source { get; init; }
    
    LocalFile Target { get; init; }
            
    ItemStatus Status { get; set; }
    
    int IoBufferSize { get; set; }
    int BlockBufferSize { get; set; }
    int TotalBufferSize { get; set; }
    
    double Progress { get; set; }
    
    Exception? Exception { get; set; }

    void ResetStatus();
}