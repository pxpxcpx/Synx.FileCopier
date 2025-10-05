using System.Collections;
using System.CommandLine;
using System.Timers;
using Synx.Common.Abstractions;
using Synx.Common.IO;
using Synx.Common.IO.Helpers;
using Synx.Common.Progressing.EventArgs;
using Synx.FileCopier.Copiers;
using Synx.FileCopier.Copiers.ChannelCopier;
using Synx.FileCopier.Models;
using Synx.FileCopier.Models.CopyTask;
using Synx.FileCopier.Scheduler;

namespace Synx.FileCopier;

public class Cli
{
    private static Dictionary<CPath, FileSystemEntryType> _sourcePropertyPair = new();

    private static List<CopyTaskList<ICopyTask>> _taskLists = new();

    private static Dictionary<ChannelCopier, CopyTaskList<ICopyTask>> _replicatorTaskListDict = new();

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

    record ParsedValue(
        string? Source,
        string? Destination,
        int Multithreading,
        bool UseVerification,
        int ProgressInterval,
        bool FlushAfterWrite)
    {
        public string? Source = Source;
        public string? Destination = Destination;
        public int Multithreading = Multithreading;
        public bool UseVerification = UseVerification;
        public int ProgressInterval = ProgressInterval;
        public bool FlushAfterWrite = FlushAfterWrite;
    }

    #endregion

    public static Task<int> Main(string[] args)
    {
        var rootCommand = new RootCommand
        {
            Description = "Synx File Copier CLI"
        };
        SetupRootCommand();

        rootCommand.SetAction(ParseAndInvoke);
        var parseResult = rootCommand.Parse(args);

        return parseResult.InvokeAsync();

        void SetupRootCommand()
        {
            rootCommand.Arguments.Add(SourceArgument);
            rootCommand.Arguments.Add(DestinationArgument);
            rootCommand.Options.Add(MultithreadingOption);
            rootCommand.Options.Add(UseVerificationOption);
            rootCommand.Options.Add(ProgressIntervalOption);
            rootCommand.Options.Add(FlushAfterWriteOption);
        }
    }

    private static async Task<int> ParseAndInvoke(ParseResult r, CancellationToken ct)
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
            Console.WriteLine("Single-file input detected, multithreading will be disabled.");
            
            if (!File.Exists(parsedValue.Source))
                throw new FileNotFoundException("Source file not found.", parsedValue.Source);
            
            await ProcessSingleFile(parsedValue);
            return 0;
        }

        if (!Directory.Exists(parsedValue.Source))
            throw new DirectoryNotFoundException($"Source directory {parsedValue.Source} not found.");

        return 0;

        ParsedValue GetValue(ParseResult result)
        {
            var source = result.GetValue(SourceArgument);
            var destination = result.GetValue(DestinationArgument);
            var multiThreadsCount = result.GetValue(MultithreadingOption);
            var useVerification = result.GetValue(UseVerificationOption);
            var progressInterval = result.GetValue(ProgressIntervalOption);
            var flushAfterWrite = result.GetValue(FlushAfterWriteOption);
            return new ParsedValue(source, destination, multiThreadsCount, useVerification, progressInterval,
                flushAfterWrite);
        }
    }

    #region Process

    // TODO
    private static async Task ProcessSingleFile(ParsedValue value)
    {
        var pair = new Dictionary<CPath, CPath> { { new CPath(value.Source), new CPath(value.Destination) } };
        var scheduled = ScheduleCopyTasks(pair);

        var transformed = new CopyTaskList<ICopyTask>();
        transformed.AddRange(scheduled.First());

        var copier = new ChannelCopier(
            transformed, 
            OnProgressHelperReported,
            null,
            value.ProgressInterval, null);
        
        await RunCopier(copier);
    }

    private static async Task RunCopier(ChannelCopier copier)
    {
        await copier.ProcessAsync();
    }

    #endregion

    #region Schedule

    private static IEnumerable<CopyTaskList<CopyTask>> ScheduleCopyTasks(Dictionary<CPath, CPath> pair,
        bool enableMultiThread = false,
        int threadsCount = 1)
    {
        var scheduler =
            new Scheduler<CopyTaskList<CopyTask>, CopyTask>(pair, enableMultiThread: enableMultiThread,
                numberOfThreads: threadsCount);
        var taskLists = new List<CopyTaskList<ICopyTask>>();
        scheduler.GenerateTaskList();
        return scheduler.ScheduleTask();
    }

    private static void GenerateTaskList(string source, string target, bool enableMultiThread = false,
        int threadsCount = 1)
    {
        var d = GenerateSourceTargetPair(source, target);
        var scheduler =
            new Scheduler<CopyTaskList<CopyTask>, CopyTask>(d, enableMultiThread: enableMultiThread,
                numberOfThreads: threadsCount);
        var taskLists = new List<CopyTaskList<ICopyTask>>();
        scheduler.GenerateTaskList();
        var scheduleTask = ScheduleCopyTasks(d, enableMultiThread, threadsCount);

        foreach (var taskList in scheduleTask)
        {
            var newT = new CopyTaskList<ICopyTask>();
            newT.AddRange(taskList);
            taskLists.Add(newT);
        }

        _taskLists = taskLists;
        return;

        Dictionary<CPath, CPath> GenerateSourceTargetPair(string sourcePath, string targetPath)
        {
            var dict = new Dictionary<CPath, CPath>();
            _sourcePropertyPair = new LocalDirectory(sourcePath).Traverse()
                .ExpandChild();

            var sourceList = _sourcePropertyPair
                .Where(cpd => cpd.Value == FileSystemEntryType.File)
                .Select(cpd => cpd.Key)
                .ToList();

            foreach (var cpd in sourceList)
            {
                var sTarget = cpd.Absolute.Replace(sourcePath, targetPath);
                dict.Add(cpd, sTarget.ToCPath());
            }

            return dict;
        }
    }

    private static void PairReplicatorWithTaskList()
    {
        foreach (var taskList in _taskLists)
        {
            var replicator = new ChannelCopier(taskList);
            _replicatorTaskListDict.Add(replicator, taskList);
        }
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
    
    private static void OnProgressHelperReported(object? _, NumericalProgressChangedEventArgs e)
    {
        Console.WriteLine($"WP: {e.Current} / {e.Maximum}");
    }

    #endregion
}