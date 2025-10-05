using System.Buffers;

namespace Synx.FileCopier.Models.Buffering;

/// <summary>
/// 用于存放数据的缓冲区
/// </summary>
public readonly struct BufferBlock(IMemoryOwner<byte> data, long position, int length) : IDisposable
{
    /// <summary>
    /// 数据
    /// </summary>
    public readonly IMemoryOwner<byte> Data = data;
    
    /// <summary>
    /// 起始位置指针，包含起始位
    /// </summary>
    public readonly long Position = position;
    
    /// <summary>
    /// 长度，包含头尾
    /// </summary>
    public readonly int Length = length;

    /// <summary>
    /// 释放资源
    /// </summary>
    public void Dispose() => Data?.Dispose();
}