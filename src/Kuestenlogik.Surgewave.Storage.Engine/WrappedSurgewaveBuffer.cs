using System.Buffers;

namespace Kuestenlogik.Surgewave.Storage.Engine;

/// <summary>
/// A Surgewave buffer that wraps existing memory without owning it.
/// </summary>
public sealed class WrappedSurgewaveBuffer : ISurgewaveBuffer
{
    private ReadOnlyMemory<byte> _memory;
    private bool _disposed;

    /// <inheritdoc/>
    public int Length => _memory.Length;

    /// <inheritdoc/>
    public ReadOnlySpan<byte> Span
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _memory.Span;
        }
    }

    /// <inheritdoc/>
    public ReadOnlyMemory<byte> Memory
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _memory;
        }
    }

    /// <summary>Wraps the given memory without copying it.</summary>
    public WrappedSurgewaveBuffer(ReadOnlyMemory<byte> memory)
    {
        _memory = memory;
    }

    /// <inheritdoc/>
    public bool TryGetMemory(out ReadOnlyMemory<byte> memory)
    {
        if (_disposed)
        {
            memory = default;
            return false;
        }
        memory = _memory;
        return true;
    }

    /// <inheritdoc/>
    public MemoryHandle Pin()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _memory.Pin();
    }

    /// <inheritdoc/>
    public void CopyTo(Span<byte> destination)
    {
        Span.CopyTo(destination);
    }

    /// <inheritdoc/>
    public byte[] ToArray()
    {
        return Span.ToArray();
    }

    /// <inheritdoc/>
    public ISurgewaveBuffer Slice(int start, int length)
    {
        if (start < 0 || length < 0 || start + length > _memory.Length)
            throw new ArgumentOutOfRangeException(nameof(start), "Slice parameters out of range");

        ObjectDisposedException.ThrowIf(_disposed, this);

        return new WrappedSurgewaveBuffer(_memory.Slice(start, length));
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        _disposed = true;
        _memory = default;
    }
}
