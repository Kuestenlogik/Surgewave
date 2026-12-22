using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Operations.Performance;
using Kuestenlogik.Surgewave.Client.Tests.Fakes;
using Kuestenlogik.Surgewave.Protocol.Native;
using Xunit;
using Answer = Kuestenlogik.Surgewave.Client.Tests.Fakes.ScriptedNativeServer.Answer;

// NOT ...Tests.Performance to avoid shadowing relative references the way a
// ...Tests.Consumer namespace shadowed Client.Consumer.
namespace Kuestenlogik.Surgewave.Client.Tests.Components;

/// <summary>
/// Deterministic semantics tests for <see cref="SurgewavePrefetchingConsumer"/> (#102):
/// the fetcher runs ahead of consumption and messages are handed out strictly in
/// offset order from the buffered batches.
/// </summary>
public class SurgewavePrefetchingConsumerTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task FetcherRunsAheadOfConsumption_AndHandsOutInStrictOffsetOrder()
    {
        var fake = new FakeSurgewaveTransport();
        for (int i = 0; i < 100; i++)
            fake.Append("t", 0, key: null, new byte[100]); // ~128 bytes/message on the wire

        // Signals as soon as the background fetcher asks for an offset beyond the
        // first batch — before the test consumed anything at all.
        var fetchedAhead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fake.OnFetchAsync = req =>
        {
            if (req.Offset > 0) fetchedAhead.TrySetResult();
            return Task.CompletedTask;
        };

        await using var client = new SurgewaveNativeClient(fake);
        await client.ConnectAsync(TestContext.Current.CancellationToken);

        // ~30 messages per fetch → several batches for 100 messages.
        await using var consumer = new SurgewavePrefetchingConsumer(
            client, "t", 0, startOffset: 0, maxBytesPerFetch: 3900);

        // Prefetch happens without any consumption.
        await fetchedAhead.Task.WaitAsync(TestTimeout);

        for (int i = 0; i < 100; i++)
        {
            var msg = await consumer.ConsumeAsync(TestContext.Current.CancellationToken)
                .AsTask().WaitAsync(TestTimeout);
            Assert.NotNull(msg);
            Assert.Equal(i, msg!.Offset);
        }
    }

    /// <summary>
    /// The fetcher swallowed every failure and asked again every 100 ms, on a connection nothing would be answered
    /// on any more, and a caller waited for a message with no end (#289).
    /// </summary>
    [Fact]
    public async Task WhenTheConnectionIsLost_WhatWasFetchedIsHandedOut_AndTheNextCallFailsWithWhy()
    {
        var ct = TestContext.Current.CancellationToken;
        var fake = new FakeSurgewaveTransport();
        for (int i = 0; i < 3; i++)
            fake.Append("t", 0, key: null, new byte[100]);

        // The fetch behind the three messages finds the connection gone.
        fake.OnFetchAsync = req =>
        {
            if (req.Offset >= 3) fake.SimulateConnectionLoss();
            return Task.CompletedTask;
        };

        await using var client = new SurgewaveNativeClient(fake);
        await client.ConnectAsync(ct);
        await using var consumer = new SurgewavePrefetchingConsumer(client, "t", 0, startOffset: 0);

        for (int i = 0; i < 3; i++)
        {
            var msg = await consumer.ConsumeAsync(ct).AsTask().WaitAsync(TestTimeout, ct);
            Assert.Equal(i, msg!.Offset);
        }

        var lost = await Assert.ThrowsAsync<IOException>(() => consumer.ConsumeAsync(ct).AsTask().WaitAsync(TestTimeout, ct));
        Assert.Contains("connection loss", lost.Message, StringComparison.Ordinal);

        // And every call after it, the ones that do not wait as well.
        Assert.Throws<IOException>(() => consumer.Consume());
        Assert.Throws<IOException>(() => consumer.ConsumeBatch());
        await Assert.ThrowsAsync<IOException>(() => consumer.ConsumeBatchAsync(ct).AsTask().WaitAsync(TestTimeout, ct));
    }

    /// <summary>
    /// A fetch the broker refuses was asked again every 100 ms, with no end and no word to the caller (#301).
    /// </summary>
    [Fact]
    public async Task ATopicThatDoesNotExistIsSaidToTheCallerAtOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        var fetches = 0;
        await using var server = new ScriptedNativeServer(_ =>
        {
            Interlocked.Increment(ref fetches);
            return Answer.Error(SurgewaveErrorCode.TopicNotFound, "no such topic");
        });
        await using var client = new SurgewaveNativeClient("127.0.0.1", server.Port);
        await client.ConnectAsync(ct).WaitAsync(TestTimeout, ct);
        await using var consumer = new SurgewavePrefetchingConsumer(client, "missing", 0);

        var refused = await Assert.ThrowsAsync<ProtocolException>(() => consumer.ConsumeAsync(ct).AsTask().WaitAsync(TestTimeout, ct));

        Assert.Equal(SurgewaveErrorCode.TopicNotFound, refused.ErrorCode);
        Assert.Equal(1, fetches);
        await Assert.ThrowsAsync<ProtocolException>(() => consumer.WaitForBufferAsync(10, ct).WaitAsync(TestTimeout, ct));
    }

    /// <summary>A partition between two leaders is asked again, and given up on once it has had none for long enough.</summary>
    [Fact]
    public async Task APartitionWithoutALeaderIsAskedAgainUntilTheTimeIsOver()
    {
        var ct = TestContext.Current.CancellationToken;
        var fetches = 0;
        await using var server = new ScriptedNativeServer(request =>
        {
            if (request.OpCode == SurgewaveOpCode.Fetch)
                Interlocked.Increment(ref fetches);
            return Answer.Error(SurgewaveErrorCode.NotLeader, "not the leader");
        });
        await using var client = new SurgewaveNativeClient("127.0.0.1", server.Port);
        await client.ConnectAsync(ct).WaitAsync(TestTimeout, ct);
        await using var consumer = new SurgewavePrefetchingConsumer(
            client, "moving", 0, startOffset: 0, prefetchCount: 50000, maxBytesPerFetch: 1024, retryFor: TimeSpan.FromSeconds(1));

        var refused = await Assert.ThrowsAsync<ProtocolException>(() => consumer.ConsumeBatchAsync(ct).AsTask().WaitAsync(TestTimeout, ct));

        // At once, then after 100, 200 and 400 ms: the next would be after the second is over.
        Assert.Equal(SurgewaveErrorCode.NotLeader, refused.ErrorCode);
        Assert.InRange(fetches, 2, 4);
    }

    [Fact]
    public async Task WaitForBufferEndsWithTheEndOfThePartitionAndWithTheConsumer()
    {
        var ct = TestContext.Current.CancellationToken;
        var fake = new FakeSurgewaveTransport();
        for (int i = 0; i < 3; i++)
            fake.Append("t", 0, key: null, new byte[100]);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fake.OnFetchAsync = _ => hold.Task;
        await using var client = new SurgewaveNativeClient(fake);
        await client.ConnectAsync(ct);

        await using (var consumer = new SurgewavePrefetchingConsumer(client, "t", 0))
        {
            var waiting = consumer.WaitForBufferAsync(minMessageCount: 100_000, ct);
            Assert.False(waiting.IsCompleted);
            hold.SetResult();
            await waiting.WaitAsync(TestTimeout, ct);
            Assert.True(consumer.EndOfPartition);
        }

        // The fetch is under way and does not notice that the consumer goes: the wait ends all the same.
        var fetching = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fake.OnFetchAsync = _ =>
        {
            fetching.TrySetResult();
            return release.Task;
        };
        var disposed = new SurgewavePrefetchingConsumer(client, "t", 0);
        var pending = disposed.WaitForBufferAsync(minMessageCount: 1, ct);
        await fetching.Task.WaitAsync(TestTimeout, ct);
        var disposing = disposed.DisposeAsync();
        await pending.WaitAsync(TestTimeout, ct);
        release.SetResult();
        await disposing;
        await disposed.DisposeAsync(); // once more does nothing (#311)
    }
}
