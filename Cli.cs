using System.CommandLine;
using Synx.Common;
using Synx.Common.Abstractions;
using Synx.Common.IO;
using Synx.Common.IO.Helpers;
using Synx.Common.Progressing.EventArgs;
using Synx.FileCopier.Copiers.ChannelCopier;
using Synx.FileCopier.Copiers.ParallelCopier;
using Synx.FileCopier.Events;
using Synx.FileCopier.Models.CopyTask;
using Synx.FileCopier.Scheduler;

namespace Synx.FileCopier;

public sealed class Cli
{
    private static Dictionary<CPath, FileSystemEntryType> _sourcePropertyPair = new();

    private static List<CopyTaskList<ICopyTask>> _taskLists = new();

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
        int? TotalBufferSize,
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
        _sourcePropertyPair = new LocalDirectory(parsedValue.Source).Traverse().ExpandChild();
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

        CreateEmptyDirectories(parsedValue.Source, parsedValue.Destination);
        return !Directory.Exists(parsedValue.Source)
            ? throw new DirectoryNotFoundException($"Source directory {parsedValue.Source} not found.")
            : 0;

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
                source, destination, multiThreadsCount, autoBufferSize, totalBufferSize, blockBufferSize, ioBufferSize,
                useVerification, progressInterval, flushAfterWrite);
        }
    }

    #region Process

    private const int DefaultTotalBufferSize = Constants.MiB * 512;
    private const int DefaultIoBufferSize = Constants.MiB;

    private static async Task ProcessSingleFile(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var pair = new Dictionary<CPath, CPath> { { new CPath(value.Source), new CPath(value.Destination) } };
        var scheduled = pair.ScheduleCopyTasks().ToList();
        _totalSize = scheduled.Sum(t => t.TotalSize);
        var transformed = new CopyTaskList<ICopyTask>();
        transformed.AddRange(scheduled.First());

        var copier = new ParallelCopier(
            transformed,
            value.Multithreading,
            DefaultTotalBufferSize,
            DefaultIoBufferSize,
            null,
            SingleFileProgressChanged,
            value.ProgressInterval);

        await copier.ProcessAsync();
    }

    private static async Task ParallelCopierProcessAsync(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var taskList = ScheduleUtils.GenerateTaskList(value.Source, value.Destination).ToList();
        _totalSize = taskList.Sum(t => t.TotalSize);

        var c = new ParallelCopier(
            taskList[0],
            value.Multithreading,
            value.TotalBufferSize ?? DefaultTotalBufferSize,
            value.IoBufferSize ?? DefaultIoBufferSize,
            null,
            SingleFileProgressChanged,
            value.ProgressInterval,
            value.FlushAfterWrite);

        await c.ProcessAsync();
    }

    private static async Task ChannelCopierProcessAsync(CliParsedValue value)
    {
        ArgumentNullException.ThrowIfNull(value.Source);
        ArgumentNullException.ThrowIfNull(value.Destination);
        var taskLists = ScheduleUtils.GenerateTaskList(
            value.Source, value.Destination, value.Multithreading != 1, value.Multithreading,
            value.TotalBufferSize, value.BlockBufferSize, value.IoBufferSize).ToList();
        _totalSize = taskLists.Sum(t => t.TotalSize);

        var copiers = new List<ChannelCopier>();
        foreach (var taskList in taskLists)
        {
            var c = new ChannelCopier(
                taskList,
                SingleFileProgressChanged,
                CopyTaskListProgressHelper,
                SingleFileCompleted,
                value.ProgressInterval,
                null,
                value.FlushAfterWrite);
            copiers.Add(c);
        }

        await Parallel.ForEachAsync(copiers, async (s, _) => await s.ProcessAsync());
    }

    #endregion

    #region Utils

    private static void CreateEmptyDirectories(string sourcePath, string targetPath)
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


    private static long _totalSize;
    private static long _current;

    private static void SingleFileProgressChanged(object? sender, NumericalProgressChangedEventArgs e)
    {
        Console.WriteLine($"{e.Progress}% {e.Maximum}");
    }

    private static void CopyTaskListProgressHelper(object? sender, NumericalProgressChangedEventArgs e)
    {
        // 收集所有的总进度
        _current += (long)e.Difference;
        Console.WriteLine($"Total progress: {(float)_current / _totalSize}% {e.Maximum}");
    }

    private static void SingleFileCompleted(object? sender, CopyTaskCompletedEventArgs e)
    {
        Console.WriteLine($"File copied: {e.CompletedCopyTask.Source} -> {e.CompletedCopyTask.Target}");
    }

    #endregion
}