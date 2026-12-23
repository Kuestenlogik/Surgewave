namespace Kuestenlogik.Surgewave.Storage.Engine;

/// <summary>
/// Empty read lease singleton.
/// </summary>
public sealed class EmptyStorageReadLease : IStorageReadLease
{
    /// <summary>The one instance.</summary>
    public static readonly EmptyStorageReadLease Instance = new();

    private EmptyStorageReadLease() { }

    /// <inheritdoc/>
    public ISurgewaveBuffer Data => EmptySurgewaveBuffer.Instance;

    /// <inheritdoc/>
    public IReadOnlyList<int> BatchOffsets => [];

    /// <inheritdoc/>
    public ISurgewaveBuffer GetBatch(int index)
        => throw new ArgumentOutOfRangeException(nameof(index));

    /// <inheritdoc/>
    public void Dispose() { } // No-op for singleton
}
