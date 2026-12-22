using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The timestamps of a batch's records, as its header gives them (#328): the base timestamp plus the record's delta,
/// or, in a batch the broker stamped with the append time, the batch's maximum timestamp for every record.
/// </summary>
/// <remarks>
/// A broker that stamps a batch changes the header alone, as Kafka's does: the records may be compressed, and keep the
/// deltas their producer wrote. A reader that adds them up regardless reports the producer's time.
/// </remarks>
public readonly struct RecordTimestamps
{
    private readonly long _time;
    private readonly bool _isAppendTime;

    private RecordTimestamps(long time, bool isAppendTime)
    {
        _time = time;
        _isAppendTime = isAppendTime;
    }

    /// <summary>The timestamps of <paramref name="batch"/>, which holds a batch header at least.</summary>
    public static RecordTimestamps Of(ReadOnlySpan<byte> batch)
    {
        var isAppendTime = IsAppendTime(batch);
        var at = isAppendTime ? KafkaConstants.RecordBatch.MaxTimestampOffset : KafkaConstants.RecordBatch.BaseTimestampOffset;
        return new RecordTimestamps(BinaryPrimitives.ReadInt64BigEndian(batch[at..]), isAppendTime);
    }

    /// <summary>The timestamp of the record with <paramref name="delta"/>.</summary>
    public long At(long delta) => _isAppendTime ? _time : _time + delta;

    /// <summary>Whether <paramref name="batch"/> carries the append time.</summary>
    public static bool IsAppendTime(ReadOnlySpan<byte> batch)
        => KafkaConstants.Attributes.IsLogAppendTime(
            BinaryPrimitives.ReadInt16BigEndian(batch[KafkaConstants.RecordBatch.AttributesOffset..]));

    /// <summary>
    /// Stamps <paramref name="batch"/> with the append time. Its checksum is no longer right afterwards.
    /// </summary>
    internal static void StampAppendTime(Span<byte> batch, long now)
    {
        var attributes = batch[KafkaConstants.RecordBatch.AttributesOffset..];
        BinaryPrimitives.WriteInt16BigEndian(
            attributes, (short)(BinaryPrimitives.ReadInt16BigEndian(attributes) | KafkaConstants.Attributes.TimestampTypeBit));
        BinaryPrimitives.WriteInt64BigEndian(batch[KafkaConstants.RecordBatch.MaxTimestampOffset..], now);
    }

    /// <summary>
    /// The checksum to append <paramref name="batch"/> with, and how to write it. The batch is stamped first where
    /// the topic wants the append time: checked as its producer sent it, then summed anew.
    /// </summary>
    internal static uint PrepareAppend(
        Span<byte> batch, bool appendTime, ref BatchCrcMode crcMode, string topic, int partition)
    {
        if (!appendTime || batch.Length < KafkaConstants.RecordBatch.HeaderSize)
            return RecordBatchValidator.PrepareAppendCrc(batch, crcMode, topic, partition);

        if (crcMode == BatchCrcMode.Validate)
            RecordBatchValidator.PrepareAppendCrc(batch, crcMode, topic, partition);
        StampAppendTime(batch, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        crcMode = BatchCrcMode.Recompute;
        return RecordBatchValidator.PrepareAppendCrc(batch, crcMode, topic, partition);
    }
}

/// <summary>
/// What a topic takes for the timestamps of produced records: <c>message.timestamp.type</c>,
/// <c>message.timestamp.before.max.ms</c> and <c>message.timestamp.after.max.ms</c> (#328).
/// </summary>
/// <param name="IsAppendTime">Whether the broker stamps the batch, so that the producer's timestamps do not matter.</param>
/// <param name="BeforeMaxMs">How far in the past a timestamp may be.</param>
/// <param name="AfterMaxMs">How far in the future.</param>
public readonly record struct TimestampRules(bool IsAppendTime, long BeforeMaxMs, long AfterMaxMs)
{
    /// <summary>The topic config that says whose clock stamps the records.</summary>
    public const string TypeConfig = "message.timestamp.type";

    /// <summary>The topic config for how far in the past a record's timestamp may be.</summary>
    public const string BeforeMaxConfig = "message.timestamp.before.max.ms";

    /// <summary>The topic config for how far in the future.</summary>
    public const string AfterMaxConfig = "message.timestamp.after.max.ms";

    /// <summary>The producer's timestamps, whatever they are.</summary>
    public static TimestampRules Unbounded => new(false, long.MaxValue, long.MaxValue);

    /// <summary>The rules of a topic with <paramref name="config"/>, the broker's bounds where it has none of its own.</summary>
    public static TimestampRules Of(IReadOnlyDictionary<string, string>? config, long beforeMaxMs, long afterMaxMs) => config is null
        ? new(false, beforeMaxMs, afterMaxMs)
        : new(WantsAppendTime(config), Bound(config, BeforeMaxConfig, beforeMaxMs), Bound(config, AfterMaxConfig, afterMaxMs));

    /// <summary>Whether a topic with <paramref name="config"/> has its batches stamped with the append time.</summary>
    public static bool WantsAppendTime(IReadOnlyDictionary<string, string> config)
        => config.TryGetValue(TypeConfig, out var type) && type == "LogAppendTime";

    /// <summary>Why <paramref name="value"/> is none for <paramref name="config"/>; null where it is, or for another config.</summary>
    public static string? Refusal(string config, string value) => config switch
    {
        TypeConfig when value is not ("CreateTime" or "LogAppendTime")
            => $"Invalid value {value} for configuration {config}: String must be one of: CreateTime, LogAppendTime",
        BeforeMaxConfig or AfterMaxConfig when !(long.TryParse(value, out var bound) && bound >= 0)
            => $"Invalid value {value} for configuration {config}: Value must be at least 0",
        _ => null,
    };

    /// <summary>Whether a record with <paramref name="timestamp"/> is taken at <paramref name="now"/>.</summary>
    public bool Takes(long timestamp, long now)
    {
        if (IsAppendTime)
            return true;
        var (earliest, latest) = RangeAt(now);
        return timestamp >= earliest && timestamp <= latest;
    }

    /// <summary>The earliest and the latest timestamp taken at <paramref name="now"/>.</summary>
    internal (long Earliest, long Latest) RangeAt(long now)
        => (now - BeforeMaxMs, AfterMaxMs > long.MaxValue - now ? long.MaxValue : now + AfterMaxMs);

    private static long Bound(IReadOnlyDictionary<string, string> config, string name, long otherwise)
        => config.TryGetValue(name, out var value) && long.TryParse(value, out var bound) && bound >= 0 ? bound : otherwise;
}
