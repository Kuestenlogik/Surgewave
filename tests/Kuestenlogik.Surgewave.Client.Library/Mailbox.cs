using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Consumer;

namespace Kuestenlogik.Surgewave.Client.Library;

/// <summary>Leaves letters in a topic and takes them out again.</summary>
public sealed class Mailbox : IAsyncDisposable
{
    private readonly ISurgewaveClient _client;
    private readonly string _topic;

    private Mailbox(ISurgewaveClient client, string topic)
    {
        _client = client;
        _topic = topic;
    }

    public static async Task<Mailbox> OpenAsync(string bootstrapServers, string topic, CancellationToken cancellationToken) =>
        new(await new SurgewaveClientBuilder(bootstrapServers).UseSurgewaveProtocol().WithClientId("mailbox").BuildAsync(cancellationToken), topic);

    public async Task<long> PutAsync(string recipient, string letter, CancellationToken cancellationToken)
    {
        await using var producer = _client.CreateProducer<string, string>();
        return (await producer.ProduceAsync(_topic, recipient, letter, cancellationToken)).Offset;
    }

    public async Task<ConsumeResult<string, string>?> TakeAsync(long offset, CancellationToken cancellationToken)
    {
        await using var consumer = _client.CreateConsumer<string, string>();
        consumer.Assign(_topic, 0, offset);
        return await consumer.ConsumeAsync(cancellationToken);
    }

    public ValueTask DisposeAsync() => _client.DisposeAsync();
}
