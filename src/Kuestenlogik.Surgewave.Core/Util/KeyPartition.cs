using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Core.Util;

/// <summary>
/// The partition a record's key belongs to, as Kafka's default partitioner places it (murmur2, the sign bit cleared):
/// what the broker partitions for a client that cannot lands where a Kafka producer puts the same key (#335).
/// </summary>
public static class KeyPartition
{
    private const uint Seed = 0x9747b28c;
    private const uint M = 0x5bd1e995;

    /// <summary>The partition of <paramref name="key"/> among <paramref name="partitionCount"/>.</summary>
    public static int Of(ReadOnlySpan<byte> key, int partitionCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        return (int)(Murmur2(key) & 0x7fffffff) % partitionCount;
    }

    /// <summary>Kafka's <c>Utils.murmur2</c>.</summary>
    public static uint Murmur2(ReadOnlySpan<byte> data)
    {
        var h = Seed ^ (uint)data.Length;
        for (; data.Length >= 4; data = data[4..])
        {
            var k = BinaryPrimitives.ReadUInt32LittleEndian(data) * M;
            k ^= k >> 24;
            h = (h * M) ^ (k * M);
        }

        if (data.Length > 2)
            h ^= (uint)data[2] << 16;
        if (data.Length > 1)
            h ^= (uint)data[1] << 8;
        if (data.Length > 0)
            h = (h ^ data[0]) * M;

        h = (h ^ (h >> 13)) * M;
        return h ^ (h >> 15);
    }
}
