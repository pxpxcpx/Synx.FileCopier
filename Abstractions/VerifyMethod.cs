namespace Synx.FileCopier.Abstractions;

/// <summary>
/// 校验的时机，用于数据源一侧的校验方法统一只能在全部任务结束后进行校验
/// </summary>
public enum VerifyMethod
{
    /// <summary>
    /// 禁用
    /// </summary>
    Disabled = 0,
    
    /// <summary>
    /// 实时，当前由于内存占用过大未实现
    /// </summary>
    RealTime = 1,
    
    /// <summary>
    /// 实时，在单个文件完成后再读取一遍用于校验
    /// </summary>
    AfterSingleCompleted = 2,
    
    /// <summary>
    /// 非实时，在完全结束后与目标一起生成所有校验码
    /// </summary>
    AfterAll = 3,
}