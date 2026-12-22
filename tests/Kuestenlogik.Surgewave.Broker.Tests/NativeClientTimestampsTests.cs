using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;
using Message = Kuestenlogik.Surgewave.Client.Native.Message;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A timestamp that the native client gives a message arrives (#145): it was taken by the builder and never sent. The
/// broker holds it against the topic's rules, as it does a Kafka producer's.
/// </summary>
public sealed class NativeClientTimestampsTests : IAsyncLifetime
{
    private const long ThenMs = 1_700_000_000_000;

    private SurgewaveRuntime _runtime = null!;
    private SurgewaveNativeClient _client = null!;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _runtime = await SurgewaveRuntime.CreateBuilder().WithPort(0).WithStorageEngine(StorageEngines.Memory).Build().StartAsync(Token);
        _client = new SurgewaveNativeClient("127.0.0.1", _runtime.Port);
        await _client.ConnectAsync(Token);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _runtime.DisposeAsync();
    }

    [Theory]
    [InlineData(NativeAcks.Leader)]
    [InlineData(NativeAcks.AllInSyncReplicas)]
    public async Task EachMessageKeepsItsOwnAndOneWithoutGetsTheBrokersTime(short acks)
    {
        _client.RequiredAcks = acks;
        await CreateAsync("times");
        // The broker reads a clock that is a few milliseconds coarse.
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1000;

        await _client.Messaging.SendMessagesAsync(
            "times", 0, [new Message(null, [1]) { Timestamp = ThenMs }, new Message(null, [2]), new Message(null, [3]) { Timestamp = ThenMs - 5 }], Token);

        var received = (await _client.Messaging.ReceiveAsync("times", 0, 0, cancellationToken: Token)).Messages;
        Assert.Equal(3, received.Count);
        Assert.Equal(ThenMs, received[0].Timestamp);
        Assert.InRange(received[1].Timestamp, before, before + 60_000);
        Assert.Equal(ThenMs - 5, received[2].Timestamp);
    }

    [Fact]
    public async Task TheBuildersSendTimestampAndHeaders()
    {
        await CreateAsync("built");
        await _client.Messaging.Send("built").WithValue("a").WithHeader("h", "1").At(ThenMs).ExecuteAsync(Token);
        await _client.Messaging.Send("built").WithValue("b").WithHeader("h", "2").At(ThenMs + 1).Also("c").SendAllAsync(Token);
        var typed = _client.Messaging.Send<string, string>("built").WithHeader("h", "3").At(DateTimeOffset.FromUnixTimeMilliseconds(ThenMs + 2));
        await typed.WithValue("d").ExecuteAsync(Token);
        await typed.WithValue("e").SendAllAsync(Token);

        var received = (await _client.Messaging.ReceiveAsync("built", 0, 0, cancellationToken: Token)).Messages;

        Assert.Equal(["a", "b", "c", "d", "e"], received.Select(m => m.ValueString));
        Assert.Equal([ThenMs, ThenMs + 1, ThenMs + 1, ThenMs + 2, ThenMs + 2], received.Select(m => m.Timestamp));
        Assert.Equal(["1", "2", "2", "3", "3"], received.Select(m => System.Text.Encoding.UTF8.GetString(m.Headers!["h"])));
    }

    [Fact]
    public async Task ATimestampTheTopicDoesNotTakeIsRefused()
    {
        await CreateAsync("recent", (TimestampRules.BeforeMaxConfig, "60000"));

        var refused = await Assert.ThrowsAsync<ProtocolException>(() => _client.Messaging.SendMessagesAsync(
            "recent", 0, [new Message(null, [1]), new Message(null, [2]) { Timestamp = ThenMs }], Token));

        Assert.Equal(SurgewaveErrorCode.InvalidRecord, refused.ErrorCode);
        Assert.Empty((await _client.Messaging.ReceiveAsync("recent", 0, 0, maxWaitMs: 0, cancellationToken: Token)).Messages);
    }

    [Fact]
    public async Task ATopicThatStampsItsRecordsDoesSoWithTheseToo()
    {
        await CreateAsync("stamped", (TimestampRules.TypeConfig, "LogAppendTime"));

        await _client.Messaging.Send("stamped").WithValue("a").At(ThenMs).ExecuteAsync(Token);

        var received = Assert.Single((await _client.Messaging.ReceiveAsync("stamped", 0, 0, cancellationToken: Token)).Messages);
        Assert.True(received.Timestamp > ThenMs);
    }

    private Task CreateAsync(string topic, params (string Name, string Value)[] config)
        => _runtime.LogManager.CreateTopicAsync(topic, 1, config: config.ToDictionary(c => c.Name, c => c.Value), cancellationToken: Token);
}
