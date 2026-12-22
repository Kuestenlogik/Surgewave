using Google.Protobuf;
using Kuestenlogik.Surgewave.Api.Grpc.Server;

namespace Kuestenlogik.Surgewave.Api.Grpc.Mapping;

/// <summary>Records of a topic as the gRPC API sends them.</summary>
public static class GrpcRecords
{
    /// <summary>A record with the headers as a client reads them.</summary>
    public static Record Create(
        long offset, long timestamp, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, IReadOnlyDictionary<string, byte[]>? headers)
    {
        var record = Create(offset, timestamp, key, value);
        foreach (var (name, content) in headers ?? new Dictionary<string, byte[]>())
            record.Headers[name] = ByteString.CopyFrom(content);
        return record;
    }

    /// <summary>A record with the headers as the broker keeps them, see <see cref="HeaderSerializer"/>.</summary>
    public static Record Create(
        long offset, long timestamp, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, ReadOnlySpan<byte> headerBlock)
    {
        var record = Create(offset, timestamp, key, value);
        foreach (var (name, content) in HeaderSerializer.Deserialize(headerBlock))
            record.Headers[name] = content;
        return record;
    }

    /// <summary>The headers of <paramref name="record"/> as a client sends them; null without any.</summary>
    public static Dictionary<string, byte[]>? HeadersOf(Record? record)
        => record is { Headers.Count: > 0 } ? record.Headers.ToDictionary(h => h.Key, h => h.Value.ToByteArray()) : null;

    /// <summary>The timestamp that the caller gave <paramref name="record"/>, null where it is left to the broker.</summary>
    public static long? TimestampOf(Record? record) => record is { Timestamp: > 0 } ? record.Timestamp : null;

    private static Record Create(long offset, long timestamp, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value) => new()
    {
        Offset = offset,
        Timestamp = timestamp,
        Key = ByteString.CopyFrom(key),
        Value = ByteString.CopyFrom(value),
    };
}
