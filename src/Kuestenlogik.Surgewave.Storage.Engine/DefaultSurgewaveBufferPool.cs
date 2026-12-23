namespace Kuestenlogik.Surgewave.Storage.Engine;

/// <summary>
/// Default buffer pool implementation using ArrayPool.
/// </summary>
public sealed class DefaultSurgewaveBufferPool : ISurgewaveBufferPool
{
    /// <summary>The pool to use where none is given.</summary>
    public static readonly DefaultSurgewaveBufferPool Shared = new();

    /// <inheritdoc/>
    public ISurgewaveBuffer Empty => EmptySurgewaveBuffer.Instance;

    /// <inheritdoc/>
    public ISurgewaveWritableBuffer Rent(int minimumLength)
    {
        return new PooledSurgewaveBuffer(minimumLength);
    }

    /// <inheritdoc/>
    public ISurgewaveBuffer RentAndCopy(ReadOnlySpan<byte> source)
    {
        if (source.IsEmpty)
            return EmptySurgewaveBuffer.Instance;

        var buffer = new PooledSurgewaveBuffer(source.Length);
        source.CopyTo(((ISurgewaveWritableBuffer)buffer).Span);
        return buffer;
    }

    /// <inheritdoc/>
    public ISurgewaveBuffer Wrap(ReadOnlyMemory<byte> memory)
    {
        if (memory.IsEmpty)
            return EmptySurgewaveBuffer.Instance;

        return new WrappedSurgewaveBuffer(memory);
    }
}
