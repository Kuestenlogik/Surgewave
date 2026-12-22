using Kuestenlogik.Surgewave.Streams.Runtime;

namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Sink node that routes records to dynamically computed topics.
/// The topic is determined per-record by evaluating the topicExtractor function.
/// </summary>
internal sealed class DynamicSinkNode<TKey, TValue> : ProcessorNode
{
    private readonly ISerde<TKey> _keySerde;
    private readonly ISerde<TValue> _valueSerde;
    private readonly Func<TKey, TValue, string> _topicExtractor;
    private readonly SinkFormat<TKey, TValue>? _format;
    public Action<string, byte[], byte[], long>? OutputHandler { get; set; }

    public DynamicSinkNode(
        string name,
        ISerde<TKey> keySerde,
        ISerde<TValue> valueSerde,
        Func<TKey, TValue, string> topicExtractor,
        Produced<TKey, TValue>? produced = null)
        : base(name)
    {
        _keySerde = keySerde;
        _valueSerde = valueSerde;
        _topicExtractor = topicExtractor;
        _format = produced is null ? null : new SinkFormat<TKey, TValue>(keySerde, valueSerde, produced);
    }

    public override void Init(ProcessorContext context) => Context = context;

    public override void Process(byte[] key, byte[] value, long timestamp)
    {
        var k = _keySerde.Deserialize(key);
        var v = _valueSerde.Deserialize(value);
        var topic = _topicExtractor(k, v);
        var record = _format?.Convert(topic, key, value) ?? new OutputRecord(topic, null, key, value);
        if (OutputHandler is not null)
            OutputHandler(topic, record.Key, record.Value, timestamp);
        else
            Context?.Producer?.Send(record);
    }

    public override void Close() { }
}
