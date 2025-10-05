using System.Diagnostics;
using Synx.Common.Abstractions;
using Synx.Common.IO.Providers.File;
using Synx.Common.Progressing;
using Synx.Common.Progressing.Handler;
using Synx.Common.Utils;
using Synx.FileCopier.Events;
using Synx.FileCopier.Models;
using Timer = System.Timers.Timer;

namespace Synx.FileCopier.Copiers;

public abstract class CopierBase<TSingleTask, TTaskList> : ICopier<TSingleTask, TTaskList>
    where TSingleTask : class, ICopyTask
    where TTaskList : ICopyTaskList<TSingleTask>
{
    protected readonly IFileSystem FileSystemProvider = LocalFileSystem.Instance;
    
    public TSingleTask CopyTask { get; protected set; }
    public TTaskList CopyTaskList { get; protected set; }
    protected readonly bool FlushAfterWrite;

    protected long FileSize { get; set; }
    protected string SFilePath = string.Empty;

    public ProcessorStatus Status
    {
        get => ProcessorStatus;
        protected set => SetStatus(value);
    }
    protected ProcessorStatus ProcessorStatus = ProcessorStatus.Ready;
    protected readonly CancellationTokenSource CancellationTokenSource;
    protected readonly CancellationToken CancellationToken;

    public int ProgressReportingInterval { get; init; } = 1000;
    public NumericalProgressHelper ProgressHelper { get; protected set; }
    protected Timer PollingTimer;

    public event CopyTaskCompletedEventHandler? CopyTaskCompleted;
    public event NumericalProgressChangedEventHandler? WriterProgressReported;

    protected CopierBase(
        TTaskList copyTaskList,
        CancellationTokenSource? cancellationTokenSource = null,
        bool flushAfterWrite = false)
    {
        CopyTaskList = copyTaskList;
        CancellationTokenSource = cancellationTokenSource ?? new CancellationTokenSource();
        CancellationToken = CancellationTokenSource.Token;
        FlushAfterWrite = flushAfterWrite;
    }

    public abstract void PreProcess();

    protected abstract void ChangeTask(TSingleTask newTask);

    public abstract Task ProcessAsync();

    protected virtual void InitializeProgressHelpers()
    {
        ProgressHelper = new NumericalProgressHelper(FileSize, _ => { }, WriterProgressReported);
        PollingTimer = new Timer(ProgressReportingInterval);
    }

    protected void CreateFileSafely()
    {
        var target = CopyTask.Target.Create()
                     ?? CopyTask.Target.Create(FileConflictResolution.New);

        if (target is null)
        {
            var ex = new FileLoadException("[ERR] Copier: Failed to create target file.");
            MarkAsError(ex);
            throw ex;
        }

        SFilePath = target.Path.Absolute;
        target.Refresh();
    }

    protected virtual void CheckTask()
    {
        try
        {
            FileSize = CopyTask.Source.GetInfo().Size ?? 0;
            Console.WriteLine($"Size(bit): {FileSize} Size: {FileSize.ChangeAuto()}");
        }
        catch (Exception ex)
        {
            CopyTask.Status |= ItemStatus.Error;
            CopyTask.Exception = ex;
            throw new Exception("[ERR] Copier: Error while pre-processing\n", ex);
        }

        if (FileSize > 0 && CopyTask is { TotalBufferSize: > 0, BlockBufferSize: > 0 }) return;
        {
            var ex = new FileLoadException("[ERR] Copier: File size or buffer is zero or negative.");
            MarkAsError(ex);
        }
    }

    public virtual void Cancel()
    {
        CancellationTokenSource.Cancel();
        SetStatus(ProcessorStatus.Cancelled);
    }

    public virtual void Pause()
    {
        SetStatus(ProcessorStatus.Paused);
    }

    public virtual void Resume()
    {
        SetStatus(ProcessorStatus.Processing);
    }

    protected virtual void SetStatus(ProcessorStatus status)
    {
        Console.Write($"Status: {Enum.GetName(typeof(ProcessorStatus), ProcessorStatus)}");
        ProcessorStatus = status;
        Console.Write($" -> {Enum.GetName(typeof(ProcessorStatus), ProcessorStatus)}\n");
    }

    protected virtual void MarkAsError(Exception message)
    {
        Status = ProcessorStatus.Paused;
        Debug.WriteLine(message);
        CopyTask.Status |= ItemStatus.Error;
        CopyTask.Exception = message;
    }

    protected virtual void OnCopyTaskCompleted(object? sender, CopyTaskCompletedEventArgs e)
    {
        CopyTaskCompleted?.Invoke(sender, e);
    }
}