using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Streaming;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Streaming;
using Kuestenlogik.Surgewave.Transport;
using Xunit;

namespace Kuestenlogik.Surgewave.Client.Tests.Components;

/// <summary>
/// Several streaming consumers of one client each get their own records (#301).
/// </summary>
/// <remarks>
/// The connection has one handler per op code, and each consumer registered itself as it: the second took the first
/// one's records and dropped them, and disposing the first left the second without any.
/// </remarks>
public sealed class StreamingConsumersOfOneClientTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task EachConsumerReadsWhatIsPushedForIt_AndOneThatEndsLeavesTheOthers()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new PushingBroker();
        await using var client = new SurgewaveNativeClient(broker);
        await client.ConnectAsync(ct);

        var orders = await client.Messaging.SubscribeAsync("orders", [0], cancellationToken: ct);
        await using var payments = await client.Messaging.SubscribeAsync("payments", [0], cancellationToken: ct);
        await using var orderRecords = orders.Records.GetAsyncEnumerator(ct);
        await using var paymentRecords = payments.Records.GetAsyncEnumerator(ct);

        await broker.PushAsync("orders", 1);
        await broker.PushAsync("payments", 100);
        await broker.PushAsync("orders", 2);
        Assert.Equal(1, await NextAsync(orderRecords, ct));
        Assert.Equal(2, await NextAsync(orderRecords, ct));
        Assert.Equal(100, await NextAsync(paymentRecords, ct));

        await orders.DisposeAsync();
        await broker.PushAsync("payments", 101);
        Assert.Equal(101, await NextAsync(paymentRecords, ct));
        Assert.True(broker.HasPushHandler);

        await payments.DisposeAsync();
        Assert.False(broker.HasPushHandler);
    }

    /// <summary>One that is not read does not keep the others from theirs: the connection has one reader for all.</summary>
    [Fact]
    public async Task AConsumerNobodyReadsDoesNotHoldUpTheOthers()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new PushingBroker();
        await using var client = new SurgewaveNativeClient(broker);
        await client.ConnectAsync(ct);
        await using var idle = await client.Messaging.SubscribeAsync("orders", [0], cancellationToken: ct);
        await using var read = await client.Messaging.SubscribeAsync("payments", [0], cancellationToken: ct);

        // More than the consumer's records buffer takes.
        for (var i = 0; i < 6000; i++)
            await broker.PushAsync("orders", i).WaitAsync(Bound, ct);
        await broker.PushAsync("payments", 7);

        await using var records = read.Records.GetAsyncEnumerator(ct);
        Assert.Equal(7, await NextAsync(records, ct));

        // And what it was pushed is there when it is read, in order.
        var offsets = new List<long>();
        await foreach (var record in idle.Records.WithCancellation(ct))
        {
            offsets.Add(record.Offset);
            if (offsets.Count == 6000) break;
        }

        Assert.Equal(Enumerable.Range(0, 6000).Select(i => (long)i), offsets);
    }

    /// <summary>Everything pushed before the connection ended is read, and then why it ended is said.</summary>
    [Fact]
    public async Task WhatWasPushedBeforeTheConnectionEndedIsReadFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = new PushingBroker();
        await using var client = new SurgewaveNativeClient(broker);
        await client.ConnectAsync(ct);
        await using var consumer = await client.Messaging.SubscribeAsync("orders", [0], cancellationToken: ct);

        for (var i = 0; i < 5000; i++)
            await broker.PushAsync("orders", i);
        broker.End(new IOException("the connection ended"));

        var read = 0;
        var failure = await Assert.ThrowsAsync<IOException>(async () =>
        {
            await foreach (var _ in consumer.Records.WithCancellation(ct))
                read++;
        });
        Assert.Equal("the connection ended", failure.Message);
        Assert.Equal(5000, read);
    }

    private static async Task<long> NextAsync(IAsyncEnumerator<ReceivedMessage> records, CancellationToken ct)
    {
        Assert.True(await records.MoveNextAsync().AsTask().WaitAsync(Bound, ct));
        return records.Current.Offset;
    }

    /// <summary>A broker that accepts every subscription and pushes to it when the test says so.</summary>
    private sealed class PushingBroker : ISurgewaveTransport
    {
        private readonly TaskCompletionSource<Exception> _ended = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentDictionary<string, string> _subscriptions = new();
        private Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task>? _pushHandler;

        public bool HasPushHandler => Volatile.Read(ref _pushHandler) is not null;
        public SurgewaveTransportType TransportType => SurgewaveTransportType.Tcp;
        public bool IsConnected { get; private set; }
        public bool ServerSupportsCompression => false;
        public Task<Exception> ConnectionEnded => _ended.Task;

        public void End(Exception why) => _ended.TrySetResult(why);

        public Task PushAsync(string topic, long offset)
        {
            var pushed = new StreamRecordPayload
            {
                SubscriptionId = _subscriptions[topic],
                HighWatermark = offset + 1,
                Messages = [new StreamMessage(offset, Timestamp: 1, Key: null, Value: [1])],
            };
            var buffer = new byte[pushed.EstimateSize() + 32];
            var writer = new SurgewavePayloadWriter(buffer);
            pushed.Write(ref writer);
            return Volatile.Read(ref _pushHandler)?.Invoke(
                new SurgewaveResponseHeader { OpCode = SurgewaveOpCode.FetchResponse }, buffer.AsMemory(0, writer.Position)) ?? Task.CompletedTask;
        }

        public ValueTask ConnectAsync(CancellationToken cancellationToken = default)
        {
            IsConnected = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask<(SurgewaveResponseHeader Header, ReadOnlyMemory<byte> Payload)> SendRequestAsync(
            SurgewaveOpCode opCode, ReadOnlyMemory<byte> payload, bool compress = true, CancellationToken cancellationToken = default)
        {
            if (opCode == SurgewaveOpCode.Subscribe)
            {
                var reader = new SurgewavePayloadReader(payload.Span);
                var subscribe = SubscribePayload.Read(ref reader);
                _subscriptions[subscribe.Topic] = subscribe.SubscriptionId;
            }

            return ValueTask.FromResult((new SurgewaveResponseHeader { OpCode = opCode }, ReadOnlyMemory<byte>.Empty));
        }

        public void RegisterPushHandler(SurgewaveOpCode opCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task> handler)
            => Volatile.Write(ref _pushHandler, handler);

        public void UnregisterPushHandler(SurgewaveOpCode opCode) => Volatile.Write(ref _pushHandler, null);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
