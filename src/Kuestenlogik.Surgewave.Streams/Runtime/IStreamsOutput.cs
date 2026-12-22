namespace Kuestenlogik.Surgewave.Streams.Runtime;

/// <summary>
/// What an application has written, as the consumer needs it: offsets are committed once the records that came of the
/// input have been written, or together with them.
/// </summary>
internal interface IStreamsOutput
{
    /// <summary>
    /// Whether offsets are committed with <see cref="CommitTransactionAsync"/>, in one transaction with the records.
    /// </summary>
    bool IsTransactional { get; }

    /// <summary>Writes what has been handed over so far. Whatever fails leaves the offsets uncommitted.</summary>
    Task FlushAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Commits the records written since the last commit, and the offsets with them. Fails once the group has given the
    /// partitions of the member to another.
    /// </summary>
    Task CommitTransactionAsync(
        IReadOnlyDictionary<TopicPartition, long> offsets, string? memberId, int generation, CancellationToken cancellationToken);

    /// <summary>Forgets what has not been committed.</summary>
    Task AbortAsync(CancellationToken cancellationToken);
}
