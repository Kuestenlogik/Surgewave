namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// Record batch header compatible with Kafka format
/// </summary>
public readonly record struct RecordBatchHeader
{
    /// <summary>The offset of the first record.</summary>
    public required long BaseOffset { get; init; }

    /// <summary>The length of the batch after this field, in bytes.</summary>
    public required int BatchLength { get; init; }

    /// <summary>The epoch of the leader that wrote the batch.</summary>
    public required int PartitionLeaderEpoch { get; init; }

    /// <summary>The version of the format, 2 for all current batches.</summary>
    public required byte Magic { get; init; }

    /// <summary>The CRC-32C checksum of everything after this field.</summary>
    public required uint Crc { get; init; }

    /// <summary>
    /// The compression, the timestamp type and whether the batch is transactional or a control batch.
    /// </summary>
    public required short Attributes { get; init; }

    /// <summary>The offset of the last record, relative to the first.</summary>
    public required int LastOffsetDelta { get; init; }

    /// <summary>The timestamp of the first record, in milliseconds since the epoch.</summary>
    public required long BaseTimestamp { get; init; }

    /// <summary>The largest timestamp of a record, in milliseconds since the epoch.</summary>
    public required long MaxTimestamp { get; init; }

    /// <summary>The id of the idempotent producer, or -1.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The epoch of the idempotent producer, or -1.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary>The sequence number of the first record, or -1.</summary>
    public required int BaseSequence { get; init; }

    /// <summary>The number of records.</summary>
    public required int RecordCount { get; init; }
}
