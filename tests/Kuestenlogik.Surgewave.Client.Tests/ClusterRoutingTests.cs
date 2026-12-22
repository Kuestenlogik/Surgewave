using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Tests.Fakes;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;
using Xunit;
using Answer = Kuestenlogik.Surgewave.Client.Tests.Fakes.ScriptedNativeServer.Answer;

namespace Kuestenlogik.Surgewave.Client.Tests;

/// <summary>
/// A native client that is connected to one broker of a cluster reaches the partitions and the groups of the others:
/// what a broker refuses because another one answers for it goes there (#282).
/// </summary>
public sealed class ClusterRoutingTests
{
    private static readonly Answer NotLeader = Answer.Error(SurgewaveErrorCode.NotLeader, "Another broker leads it");
    private static readonly byte[] Offset7 = [0, 0, 0, 0, 0, 0, 0, 7];

    [Fact]
    public async Task ARequestThatIsRefusedGoesToTheLeader_AndTheNextOneGoesThereAtOnce()
    {
        await using var leader = new ScriptedNativeServer(request => Answer.Ok(request.OpCode, Offset7));
        var asked = new ConcurrentQueue<SurgewaveOpCode>();
        await using var other = new ScriptedNativeServer(request =>
        {
            asked.Enqueue(request.OpCode);
            return request.OpCode == SurgewaveOpCode.GetMetadata ? Metadata(leader: 2, (1, 1), (2, leader.Port)) : NotLeader;
        });
        await using var client = await ConnectAsync(other);

        Assert.Equal(7, await SendAsync(client));
        Assert.Equal(7, await SendAsync(client));

        Assert.Equal([SurgewaveOpCode.Produce, SurgewaveOpCode.GetMetadata], asked);
        Assert.Equal(2, leader.Requests);
    }

    [Fact]
    public async Task ALeaderThatIsNoneAnymoreIsLeftForTheNewOne()
    {
        var firstLeads = true;
        await using var first = new ScriptedNativeServer(request => firstLeads ? Answer.Ok(request.OpCode, Offset7) : NotLeader);
        await using var second = new ScriptedNativeServer(request => Answer.Ok(request.OpCode, Offset7));
        await using var other = new ScriptedNativeServer(request => request.OpCode == SurgewaveOpCode.GetMetadata
            ? Metadata(leader: firstLeads ? 2 : 3, (2, first.Port), (3, second.Port))
            : NotLeader);
        await using var client = await ConnectAsync(other);
        await SendAsync(client);

        firstLeads = false;
        Assert.Equal(7, await SendAsync(client));

        Assert.Equal(2, first.Requests);
        Assert.Equal(1, second.Requests);
    }

    [Fact]
    public async Task ARequestThatALostConnectionLeftUnansweredFails_AndTheNextOneFindsTheNewLeader()
    {
        var firstLeads = true;
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = new ScriptedNativeServer(_ =>
        {
            arrived.TrySetResult();
            return null;
        });
        await using var second = new ScriptedNativeServer(request => Answer.Ok(request.OpCode, Offset7));
        await using var other = new ScriptedNativeServer(request => request.OpCode == SurgewaveOpCode.GetMetadata
            ? Metadata(leader: firstLeads ? 2 : 3, (2, first.Port), (3, second.Port))
            : NotLeader);
        await using var client = await ConnectAsync(other);

        var unanswered = SendAsync(client);
        await arrived.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        firstLeads = false;
        await first.CloseConnectionAsync();

        // Whether it was written is not known, so it is not written a second time.
        await Assert.ThrowsAnyAsync<Exception>(() => unanswered);
        Assert.Equal(0, second.Requests);

        Assert.Equal(7, await SendAsync(client));
        Assert.Equal(1, second.Requests);
    }

    [Theory]
    [InlineData(-1)] // no leader at the moment
    [InlineData(9)]  // a leader that is not among the brokers
    public async Task WithoutALeaderToGoToTheRefusalIsTheAnswer(int leader)
    {
        await using var other = new ScriptedNativeServer(request =>
            request.OpCode == SurgewaveOpCode.GetMetadata ? Metadata(leader, (1, 1)) : NotLeader);
        await using var client = await ConnectAsync(other);

        var refused = await Assert.ThrowsAsync<ProtocolException>(() => SendAsync(client));

        Assert.Equal(SurgewaveErrorCode.NotLeader, refused.ErrorCode);
    }

    [Fact]
    public async Task ALeaderThatCannotBeReachedLeavesTheRefusal()
    {
        int gone;
        await using (var stopped = new ScriptedNativeServer(_ => null))
            gone = stopped.Port;
        await using var other = new ScriptedNativeServer(request =>
            request.OpCode == SurgewaveOpCode.GetMetadata ? Metadata(leader: 2, (2, gone)) : NotLeader);
        await using var client = await ConnectAsync(other);

        var refused = await Assert.ThrowsAsync<ProtocolException>(() => SendAsync(client));

        Assert.Equal(SurgewaveErrorCode.NotLeader, refused.ErrorCode);
    }

    [Fact]
    public async Task AGroupsRequestsGoToItsCoordinator()
    {
        await using var coordinator = new ScriptedNativeServer(request => Answer.Ok(request.OpCode, [0, 0]));
        var asked = new ConcurrentQueue<SurgewaveOpCode>();
        await using var other = new ScriptedNativeServer(request =>
        {
            asked.Enqueue(request.OpCode);
            return request.OpCode == SurgewaveOpCode.FindCoordinator
                ? Coordinator(coordinator.Port)
                : Answer.Ok(request.OpCode, [0, (byte)SurgewaveErrorCode.NotCoordinator]);
        });
        await using var client = await ConnectAsync(other);

        await client.Groups.CommitOffsetAsync("g", "", 0, "t", 0, 1, TestContext.Current.CancellationToken);
        await client.Groups.CommitOffsetAsync("g", "", 0, "t", 0, 2, TestContext.Current.CancellationToken);

        Assert.Equal([SurgewaveOpCode.CommitOffset, SurgewaveOpCode.FindCoordinator], asked);
        Assert.Equal(2, coordinator.Requests);
    }

    private static async Task<SurgewaveNativeClient> ConnectAsync(ScriptedNativeServer server)
    {
        var client = new SurgewaveNativeClient("127.0.0.1", server.Port);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        return client;
    }

    private static Task<long> SendAsync(SurgewaveNativeClient client)
        => client.Messaging.SendAsync("t", 0, null, [1], TestContext.Current.CancellationToken);

    // One topic "t" with one partition, as the broker answers GetMetadata.
    private static Answer Metadata(int leader, params (int Id, int Port)[] brokers)
    {
        var buffer = new byte[256];
        var writer = new SurgewavePayloadWriter(buffer);
        writer.WriteInt16((short)brokers.Length);
        foreach (var (id, port) in brokers)
        {
            writer.WriteInt32(id);
            writer.WriteString("127.0.0.1");
            writer.WriteInt32(port);
        }

        writer.WriteInt16(1);
        writer.WriteInt16(0);
        writer.WriteString("t");
        writer.WriteInt32(1);
        writer.WriteInt16(0);
        writer.WriteInt32(0);
        writer.WriteInt32(leader);
        return Answer.Ok(SurgewaveOpCode.GetMetadata, buffer[..writer.Position]);
    }

    private static Answer Coordinator(int port)
    {
        var buffer = new byte[64];
        var writer = new SurgewavePayloadWriter(buffer);
        new FindCoordinatorResponsePayload { ErrorCode = 0, CoordinatorId = 2, Host = "127.0.0.1", Port = port }.Write(ref writer);
        return Answer.Ok(SurgewaveOpCode.FindCoordinator, buffer[..writer.Position]);
    }
}
