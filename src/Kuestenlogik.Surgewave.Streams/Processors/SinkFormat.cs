using Kuestenlogik.Surgewave.Streams.Runtime;

namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Turns what the nodes of a topology hand on, in the format of the stream, into what a sink writes, in the format of its
/// <see cref="Produced{TKey,TValue}"/>. No key and no value stay none: no serde is asked about a tombstone.
/// </summary>
internal sealed class SinkFormat<TKey, TValue>(
    ISerde<TKey> keySerde, ISerde<TValue> valueSerde, Produced<TKey, TValue> produced)
{
    public OutputRecord Convert(string topic, byte[] key, byte[] value)
    {
        var typedKey = key.Length > 0 ? keySerde.Deserialize(key) : default;
        var typedValue = value.Length > 0 ? valueSerde.Deserialize(value) : default;
        return new OutputRecord(topic, null,
            key.Length > 0 ? produced.KeySerde.Serialize(typedKey!) : [],
            value.Length > 0 ? produced.ValueSerde.Serialize(typedValue!) : [])
        {
            Partitioner = produced.Partitioner is { } choose ? partitions => choose(typedKey!, typedValue!, partitions) : null,
        };
    }
}
