using System.Buffers;

namespace Kuestenlogik.Surgewave.Storage.Engine;

/// <summary>
/// Empty buffer singleton.
/// </summary>
public sealed class EmptySurgewaveBuffer : ISurgewaveBuffer
{
    /// <summary>The one instance.</summary>
    public static readonly EmptySurgewaveBuffer Instance = new();

    private EmptySurgewaveBuffer() { }

    /// <inheritdoc/>
    public int Length => 0;

    /// <inheritdoc/>
    public ReadOnlySpan<byte> Span => ReadOnlySpan<byte>.Empty;

    /// <inheritdoc/>
    public ReadOnlyMemory<byte> Memory => ReadOnlyMemory<byte>.Empty;

    /// <inheritdoc/>
    public bool TryGetMemory(out ReadOnlyMemory<byte> memory)
    {
        memory = ReadOnlyMemory<byte>.Empty;
        return true;
    }

    /// <inheritdoc/>
    public MemoryHandle Pin() => default;

    /// <inheritdoc/>
    public void CopyTo(Span<byte> destination) { }

    /// <inheritdoc/>
    public byte[] ToArray() => [];

    /// <inheritdoc/>
    public ISurgewaveBuffer Slice(int start, int length)
    {
        if (start != 0 || length != 0)
            throw new ArgumentOutOfRangeException(nameof(start), "Cannot slice empty buffer");
        return this;
    }

    /// <inheritdoc/>
    public void Dispose() { } // No-op for singleton
}
