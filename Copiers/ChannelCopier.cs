using System.Buffers;
using System.Threading.Channels;
using Synx.Common;
using Synx.Common.Enums;
using Synx.Common.FileSystem.Interfaces;
using Synx.Common.FileSystem.Providers.File;
using Synx.Common.Progress;
using Synx.Common.Verification.Interfaces;
using Synx.FileCopier.Abstractions;
using Synx.FileCopier.TaskList;
using Synx.FileCopier.Structures;

namespace Synx.FileCopier.Copiers;

public class ChannelCopier
{
    #region Fields & Properties

    private bool _isCompleted;
    
    public readonly IFileSystem FileSystemProvider  = SingleFileSystem.Instance;
    // private ChannelFileReader _reader; //TODO
    // private ChannelFileWriter _writer;
    private string _rFilePath;
    
    public ICopyTask CopyTask { get; set; }
    public CopyTaskList<ICopyTask> CopyTaskList { get; set; }
    
    private long _processingIndex;
    
    // 当前处理文件相关
    #region Task & File Info

    private long FileSize { get; set; }
    private long _readerPointer;
    private long _writerPointer;
    private readonly CancellationTokenSource _cancellationTokenSource;
    private readonly CancellationToken _cancellationToken;

    #endregion
    
    // 校验器
    #region Validation

    private bool _usingVerifier = false;
    private IEncryptGenerator? _encryptGenerator;

    #endregion
    
    // 缓冲区&性能相关
    #region Buffer & Performance

    private readonly int _streamBufferSize;
    private MemoryPool<byte> _bufferPool;
    private int BlockCount;
    private SemaphoreSlim _readerSemaphore;

    #endregion

    // 进度报送与状态
    #region Progress & Status

    private ProcessorStatus _processorStatus = ProcessorStatus.Ready;
    private float _intervalsPerSecond;
    public int TimeIntervalToUpdateProgress { get; init; } = 1000;

    // TODO
    // public ProcessorStatus ProcessorStatus
    // {
    //     get => _processorStatus;
    //     private set => SetStatus(value);
    // }
    
    public TimedNumericalProgressHelper ReaderProgressHelper { get; private set; }
    public TimedNumericalProgressHelper WriterProgressHelper { get; private set; }
    public TimedNumericalProgressHelper CopyTaskListProgressHelper { get; private set; }

    #endregion

    #endregion
}