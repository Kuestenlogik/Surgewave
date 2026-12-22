namespace Kuestenlogik.Surgewave.Client.Consumer;

/// <summary>
/// Event arguments for partitions revoked event.
/// </summary>
public sealed class PartitionsRevokedEventArgs : EventArgs
{
    /// <summary>
    /// The partitions that were revoked.
    /// </summary>
    public IReadOnlyList<(string Topic, int Partition)> Partitions { get; }

    /// <summary>
    /// Creates a new PartitionsRevokedEventArgs.
    /// </summary>
    public PartitionsRevokedEventArgs(IReadOnlyList<(string Topic, int Partition)> partitions)
    {
        Partitions = partitions;
    }

    /// <summary>
    /// Whether the group went on without this consumer, after its session ran out say: the partitions may be another
    /// member's already, and it is too late to commit for them.
    /// </summary>
    public bool Lost { get; init; }
}
