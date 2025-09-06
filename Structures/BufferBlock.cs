using System.Buffers;
using Synx.Common.Collections;
using Synx.FileCopier.Abstractions;

namespace Synx.FileCopier.Structures;

/// <summary>
/// 用于存放数据的缓冲区
/// </summary>
public class BufferBlock : IDisposable, IVerifiable, IReusable
{
    /// <summary>
    /// 数据
    /// </summary>
    public IMemoryOwner<byte> Data
    {
        get => _data;
        init
        {
            _data = value;
            Length = value.Memory.Length;
            Content = _data;
        }
    }
    private IMemoryOwner<byte> _data;
    
    /// <summary>
    /// 起始位置指针，包含起始位
    /// </summary>
    public long Position;
    
    /// <summary>
    /// 长度，包含头尾
    /// </summary>
    public int Length;
    
    public string Result { get; set; }

    public int ReferenceCount
    {
        get => _referenceCount;
        private set => _referenceCount = value;
    }

    private int _referenceCount;

    public int AddReference() => ReferenceCount++;

    public int RemoveReference()
    {
        if (Interlocked.Decrement(ref _referenceCount) == 0)
        {
            Console.WriteLine("Buffer disposed.");
            this.Dispose();
        }
        // Console.Error.WriteLine($"Try released: {_referenceCount}");
        return _referenceCount;
    }

    public void Dispose() => Data?.Dispose();

    public object Content { get; private set; }
}