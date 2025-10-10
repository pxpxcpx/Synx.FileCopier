using System.CommandLine;
using Synx.Common;
using Synx.Common.Abstractions;
using Synx.Common.IO;
using Synx.Common.IO.Helpers;
using Synx.Common.Progressing.EventArgs;
using Synx.FileCopier.Copiers.ChannelCopier;
using Synx.FileCopier.Copiers.ParallelCopier;
using Synx.FileCopier.Models.CopyTask;
using Synx.FileCopier.Scheduler;

namespace Synx.FileCopier;

public sealed class Cli
{
    private Dictionary<CPath, FileSystemEntryType> _sourcePropertyPair = new();

    private List<CopyTaskList<ICopyTask>> _taskLists = new();

    private Dictionary<ChannelCopier, CopyTaskList<ICopyTask>> _replicatorTaskListDict = new();

    #region Arguments & Options
    
    private static readonly Argument<string?> SourceArgument = new("source")
    {
        Description = "Source file or directory path.",
        DefaultValueFactory = _ => string.Empty,
    };

    private static readonly Argument<string> DestinationArgument = new("destination")
    {
        Description = "Destination file or directory path.",
        DefaultValueFactory = _ => string.Empty,
    };

    private static readonly Option<int> MultithreadingOption = new("--threads", "-mt", "/mt")
    {
        Description = "Number of concurrent threads for copying files.",
        DefaultValueFactory = _ => Environment.ProcessorCount,
    };

    private static readonly Option<bool> AutoBufferSizeOption = new("--auto-buffer-size", "-ab", "/ab")
    {
        Description = "Auto buffer size for copying files.",
        DefaultValueFactory = _ => true,
    };

    private static readonly Option<int?> ManualTotalBufferSizeOption = new("--manual-total-buffer-size", "-b", "/b")
    {
        Description = "Total buffer size for copying files. (MiB)",
        DefaultValueFactory = _ => null,
    };

    private static readonly Option<int?> ManualBlockBufferSizeOption = new("--manual-block-buffer-size", "-bb", "/bb")
    {
        Description = "Block buffer size for copying files. (MiB)",
        DefaultValueFactory = _ => null,
    };

    private static readonly Option<int?> ManualIoBufferSizeOption = new("--manual-io-buffer-size", "-iob", "/iob")
    {
        Description = "Io buffer size for copying files. (KiB)",
        DefaultValueFactory = _ => null,
    };

    private static readonly Option<bool> UseVerificationOption = new("--verify", "-v", "/v")
    {
        Description = "Enable verification after copying files.",
        DefaultValueFactory = _ => false,
    };

    private static readonly Option<int> ProgressIntervalOption = new("--progress-interval", "-pi", "/pi")
    {
        Description = "Interval in milliseconds for reporting progress. (1000ms = 1s)",
        DefaultValueFactory = _ => 1000,
    };

    private static readonly Option<bool> FlushAfterWriteOption = new("--flush", "-f", "/f")
    {
        Description = "Flush file buffers to disk after writing. May impact performance.",
        DefaultValueFactory = _ => false,
    };

    #endregion

    #region Parsed Value Record

    private record CliParsedValue(
        string? Source,
        string? Destination,
        int Multithreading,
        bool AutoBufferSize,
        int?  TotalBufferSize,
        int? BlockBufferSize,
        int? IoBufferSize,
        bool UseVerification,
        int ProgressInterval,
        bool FlushAfterWrite)
    {
        public readonly string? Source = Source;
        public readonly string? Destination = Destination;
        public readonly int Multithreading = Multithreading;
        public readonly bool AutoBufferSize = AutoBufferSize;
        public readonly int? TotalBufferSize = TotalBufferSize;
        public readonly int? IoBufferSize = IoBufferSize;
        public readonly int? BlockBufferSize = BlockBufferSize;
        public readonly bool UseVerification = UseVerification;
        public readonly int ProgressInterval = ProgressInterval;
        public readonly bool FlushAfterWrite = FlushAfterWrite;
    }

    #endregion

    #region CopierType

    private enum CopierType
    {
        ChannelCopier,
        ParallelCopier,
    }

    #endregion

    public static Task<int> Main(string[] args)
    {
        Command useParallelCopierCommand = new("parallel", "Using parallel copier.")
        {
            SourceArgument,
            DestinationArgument,
            MultithreadingOption,
            UseVerificationOption,
            ProgressIntervalOption,
            FlushAfterWriteOption
        };

        Command useChannelCopierCommand = new("channel", "Using channel copier.")
        {
            SourceArgument,
            DestinationArgument,
            MultithreadingOption,
            UseVerificationOption,
            ProgressIntervalOption,
            FlushAfterWriteOption
        };
        
        var rootCommand = new RootCommand
        {
            Description = "Synx File Copier CLI"
        };
        SetupParallelCommand();
        SetupChannelCommand();
        SetupRootCommand();

        rootCommand.SetAction(ParseAndInvoke);
        var parseResult = rootCommand.Parse(args);

        return parseResult.InvokeAsync();

        void SetupRootCommand()
        {
            rootCommand.Subcommands.Add(useParallelCopierCommand);
            rootCommand.Subcommands.Add(useChannelCopierCommand);
        }

        void SetupParallelCommand()
        {
            useParallelCopierCommand.Arguments.Add(SourceArgument);
            useParallelCopierCommand.Arguments.Add(DestinationArgument);
            useParallelCopierCommand.Options.Add(MultithreadingOption);
            useParallelCopierCommand.Options.Add(AutoBufferSizeOption);
            useParallelCopierCommand.Options.Add(ManualTotalBufferSizeOption);
            useParallelCopierCommand.Options.Add(ManualIoBufferSizeOption);
            useParallelCopierCommand.Options.Add(UseVerificationOption);
            useParallelCopierCommand.Options.Add(ProgressIntervalOption);
            useParallelCopierCommand.Options.Add(FlushAfterWriteOption);
            useParallelCopierCommand.SetAction(ParseParallelCommandAndInvoke);
        }

        void SetupChannelCommand()
        {
            useChannelCopierCommand.Arguments.Add(SourceArgument);
            useChannelCopierCommand.Arguments.Add(DestinationArgument);
            useChannelCopierCommand.Options.Add(MultithreadingOption);
            useChannelCopierCommand.Options.Add(AutoBufferSizeOption);
            useChannelCopierCommand.Options.Add(ManualTotalBufferSizeOption);
            useChannelCopierCommand.Options.Add(ManualBlockBufferSizeOption);
            useChannelCopierCommand.Options.Add(ManualIoBufferSizeOption);
            useChannelCopierCommand.Options.Add(UseVerificationOption);
            useChannelCopierCommand.Options.Add(ProgressIntervalOption);
            useChannelCopierCommand.Options.Add(FlushAfterWriteOption);
            useChannelCopierCommand.SetAction(ParseChannelCommandAndInvoke);
        }
    }

    private static async Task<int> ParseParallelCommandAndInvoke(ParseResult r, CancellationToken ct)
    {
        return await ParseAndInvoke(CopierType.ParallelCopier, r, ct);
    }

    private static async Task<int> ParseChannelCommandAndInvoke(ParseResult r, CancellationToken ct)
    {
        return await ParseAndInvoke(CopierType.ChannelCopier, r, ct);
    }

    private static async Task ParseAndInvoke(ParseResult r, CancellationToken ct)
    {
        await ParseAndInvoke(CopierType.ParallelCopier, r, ct);
    }
    
    private static async Task<int> ParseAndInvoke(CopierType type, ParseResult r, CancellationToken ct)
    {
        var parsedValue = GetValue(r);
        ArgumentException.ThrowIfNullOrEmpty(parsedValue.Source);
        
        Console.WriteLine($"Source: {parsedValue.Source}, Destination: {parsedValue.Destination}, " +
                          $"Mt: {parsedValue.Multithreading}, " +
                          $"Verification: {parsedValue.UseVerification}, " +
                          $"ProgressInterval: {parsedValue.ProgressInterval},  " +
                          $"FlushAfterWrite: {parsedValue.FlushAfterWrite}");

        if (IsSingleSourceFile(parsedValue.Source))
        {
            Console.WriteLine("Single-file input detected, channel copier will be disabled.");

            if (!File.Exists(parsedValue.Source))
                throw new FileNotFoundException("Source file not found.", parsedValue.Source);

            await ProcessSingleFile(parsedValue);
            return 0;
        }
        
        ArgumentNullException.ThrowIfNull(parsedValue.Destination);
        switch (type)
        {
            case CopierType.ChannelCopier:
                await ChannelCopierProcessAsync(parsedValue);
                break;
            
            case CopierType.ParallelCopier:
                await ParallelCopierProcessAsync(parsedValue);
                break;
            
            default:
                throw new ArgumentOutOfRangeException(nameof(type), type, null);
        }
        return !Directory.Exists(parsedValue.Source) ? throw new DirectoryNotFoundException($"Source directory {parsedValue.Source} not found.") : 0;

        CliParsedValue GetValue(ParseResult result)
        {
            var source = result.GetValue(SourceArgument);
            var destination = result.GetValue(DestinationArgument);
            var multiThreadsCount = result.GetValue(MultithreadingOption);
            var autoBufferSize = result.GetValue(AutoBufferSizeOption);
            var totalBufferSize = result.GetValue(ManualTotalBufferSizeOption) * Constants.KiB;
            var blockBufferSize = result.GetValue(ManualBlockBufferSizeOption) * Constants.KiB;
            var ioBufferSize = result.GetValue(ManualIoBufferSizeOption);
            var useVerification = result.GetValue(UseVerificationOption);
            var progressInterval = result.GetValue(ProgressIntervalOption);
            var flushAfterWrite = result.GetValue(FlushAfterWriteOption);
            return new CliParsedValue(
                source, destination, multiThreadsCount, autoBufferSize, totalBufferSize, blockBufferSize, ioBufferSize, useVerification, progressInterval, flushAfterWrite);
        }
    }

    #region Process

    private const int DefaultTotalBufferSize = Constants.MiB * 256;
    private const int DefaultIoBufferSize = Constants.KiB * 4;
    
    private static async Task ProcessSingleFile(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var pair = new Dictionary<CPath, CPath> { { new CPath(value.Source), new CPath(value.Destination) } };
        var scheduled = pair.ScheduleCopyTasks();
        var transformed = new CopyTaskList<ICopyTask>();
        transformed.AddRange(scheduled.First());

        var copier = new ParallelCopier(
            transformed, 
            value.Multithreading, 
            DefaultTotalBufferSize,
            DefaultIoBufferSize, 
            null, 
            (_, args) => { Console.WriteLine($"Pointer: {args.Current} " + $"{args.Progress}%"); }, 
            value.ProgressInterval);
        
        await copier.ProcessAsync();
    }

    private static async Task ParallelCopierProcessAsync(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var taskList = ScheduleUtils.GenerateTaskList(
            value.Source, value.Destination).ToList();
        
        ArgumentNullException.ThrowIfNull(value.IoBufferSize);
        
        var c = new ParallelCopier(
            taskList[0], 
            value.Multithreading, 
            value.TotalBufferSize ??  DefaultTotalBufferSize, 
            value.IoBufferSize ?? DefaultIoBufferSize, 
            null,
            (_, args) => { Console.WriteLine($"{args.Progress * 100}%"); },
            value.ProgressInterval, 
            value.FlushAfterWrite);

        await c.ProcessAsync();
    }
    
    private static async Task ChannelCopierProcessAsync(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var taskLists = ScheduleUtils.GenerateTaskList(
            value.Source, value.Destination, value.Multithreading!=1, value.Multithreading,
            value.TotalBufferSize, value.BlockBufferSize, value.IoBufferSize).ToList();

        var copiers = new List<ChannelCopier>();
        foreach (var taskList in taskLists)
        {
            var c = new ChannelCopier(
                taskList, 
                (sender, args) => { }, 
                (sender, args) => { }, 
                value.ProgressInterval, 
                null,
                value.FlushAfterWrite);
            copiers.Add(c);
        }
        
        await Parallel.ForEachAsync(copiers, async (s, _) => await s.ProcessAsync());
    }

    #endregion

    #region Utils
    
    public void PairReplicatorWithTaskList()
    {
        foreach (var taskList in _taskLists)
        {
            var replicator = new ChannelCopier(taskList);
            _replicatorTaskListDict.Add(replicator, taskList);
        }
    }
    
    private void CreateEmptyDirectories(string sourcePath, string targetPath)
    {
        var directories = _sourcePropertyPair
            .Where(cpd => cpd.Value == FileSystemEntryType.Directory)
            .Select(cpd => cpd.Key)
            .ToList();

        foreach (var d in directories)
        {
            FileObjectOperation<LocalDirectory>.Create(d.Absolute.Replace(sourcePath, targetPath));
        }
    }

    private static bool IsSingleSourceFile(string source)
        => source.InferFileSystemEntryType() is FileSystemEntryType.File;
    
    private static void OnProgressHelperReported(object? _, NumericalProgressChangedEventArgs e)
    {
        Console.WriteLine($"WP: {e.Current} / {e.Maximum}");
    }

    #endregion
}