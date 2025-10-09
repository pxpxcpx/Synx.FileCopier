using Synx.Common.Abstractions;
using Synx.Common.IO;
using Synx.Common.IO.Helpers;
using Synx.FileCopier.Models.CopyTask;

namespace Synx.FileCopier.Scheduler;

public static class ScheduleUtils
{
    public static Dictionary<CPath, CPath> GenerateSourceTargetPair(string sourcePath, string targetPath)
    {
        var dict = new Dictionary<CPath, CPath>();

        var sourceList = new LocalDirectory(sourcePath).Traverse()
            .ExpandChild()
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
    
    public static IEnumerable<CopyTaskList<CopyTask>> ScheduleCopyTasks(
        this Dictionary<CPath, CPath> pair, bool enableMultiThread = false, int threadsCount = 1)
    {
        var scheduler =
            new Scheduler<CopyTaskList<CopyTask>, CopyTask>(pair, enableMultiGroup: enableMultiThread,
                numberOfGroups: threadsCount);
        scheduler.GenerateTaskList();
        return scheduler.ScheduleTask();
    }
    
    public static IEnumerable<CopyTaskList<ICopyTask>> GenerateTaskList(
        string source, string target, bool enableMultiThread = false, int threadsCount = 1)
    {
        var d = GenerateSourceTargetPair(source, target);
        var taskLists = new List<CopyTaskList<ICopyTask>>();
        var scheduleTask = ScheduleCopyTasks(d, enableMultiThread, threadsCount);

        foreach (var taskList in scheduleTask)
        {
            var newT = new CopyTaskList<ICopyTask>();
            newT.AddRange(taskList);
            taskLists.Add(newT);
        }
        
        return taskLists;
    }
}