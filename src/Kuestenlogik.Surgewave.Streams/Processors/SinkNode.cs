using Kuestenlogik.Surgewave.Streams.Runtime;

namespace Kuestenlogik.Surgewave.Streams.Processors;

/// <summary>
/// Sink node that writes to a topic, or to <see cref="OutputHandler"/> where there is one.
/// </summary>
public sealed class SinkNode<TKey, TValue> : ProcessorNode
{
    private readonly SinkFormat<TKey, TValue>? _format;

    /// <summary>Topic the records are written to.</summary>
    public string Topic { get; }

    /// <summary>Writes the records: it gets the topic, key, value and timestamp.</summary>
    public Action<string, byte[], byte[], long>? OutputHandler { get; set; }

    /// <summary>Creates the sink node.</summary>
    public SinkNode(string name, string topic, ISerde<TKey> keySerde, ISerde<TValue> valueSerde)
        : this(name, topic, keySerde, valueSerde, produced: null)
    {
    }

    internal SinkNode(
        string name, string topic, ISerde<TKey> keySerde, ISerde<TValue> valueSerde, Produced<TKey, TValue>? produced)
        : base(name)
    {
        Topic = topic;
        _format = produced is null ? null : new SinkFormat<TKey, TValue>(keySerde, valueSerde, produced);
    }

    /// <inheritdoc/>
    public override void Init(ProcessorContext context) => Context = context;

    /// <inheritdoc/>
    public override void Process(byte[] key, byte[] value, long timestamp)
    {
        var record = _format?.Convert(Topic, key, value) ?? new OutputRecord(Topic, null, key, value);
        if (OutputHandler is not null)
            OutputHandler(Topic, record.Key, record.Value, timestamp);
        else
            Context?.Producer?.Send(record);
    }

    /// <inheritdoc/>
    public override void Close() { }
}
