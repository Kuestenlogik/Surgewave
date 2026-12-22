using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The voters of the metadata log are changed in the running quorum (#341, KIP-853): one voter at a time, by an entry
/// of the log that is in force from the moment a node holds it.
/// </summary>
/// <remarks>
/// Four nodes that reach each other in memory. 1, 2 and 3 vote by their configuration; 4 follows the log as an
/// observer. Every wait is on the network's signal that a node answered, taken before the look.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftVoterChangeTests : IAsyncDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(500);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-voters-" + Guid.NewGuid().ToString("N"));
    private readonly Network _network = new();

    [Fact]
    public async Task AnObserverThatHasCaughtUpIsAddedAndVotesOnEveryNode()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);

        var added = await leader.AddVoterAsync(4, Guid.Empty, [new RaftListener { Name = "REPLICATION", Host = "node-4", Port = 9004 }], Bound, ct);

        Assert.True(added.Outcome == VoterChangeOutcome.Done, $"{added.Outcome} in term {added.LeaderEpoch} from {added.LeaderId}: {added.Message}");
        await _network.UntilAsync(() => _network.Nodes.Values.All(n => VotersOf(n) is [1, 2, 3, 4]), ct);
        var quorum = leader.DescribeQuorum(DateTimeOffset.UtcNow);
        Assert.NotNull(quorum);
        Assert.Equal([1, 2, 3, 4], quorum.Voters.Select(v => v.NodeId));
        Assert.Empty(quorum.Observers);
        var listener = Assert.Single(leader.VotersOfLog!.Voters.Single(v => v.NodeId == 4).Listeners);
        Assert.Equal(("REPLICATION", "node-4", (ushort)9004), (listener.Name, listener.Host, listener.Port));
    }

    [Fact]
    public async Task AnUpdateIsHeldAgainstTheVotersDirectory()
    {
        // The directory is what a voter is known by (#347): an update replaced it, so a node that started under the
        // id of a voter could take its vote.
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var directory = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");
        var other = Guid.Parse("7c9e6679-7425-40de-944b-e07fc1f90ae7");
        RaftListener At(ushort port) => new() { Name = "REPLICATION", Host = "node-4", Port = port };
        RaftVoter Voter(int id) => leader.VotersOfLog!.Voters.Single(v => v.NodeId == id);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(4, directory, [At(9004)], Bound, ct)).Outcome);

        var underAnother = await leader.UpdateVoterAsync(4, other, [At(9014)], Bound, ct);
        Assert.Equal(VoterChangeOutcome.VoterNotFound, underAnother.Outcome);
        Assert.Equal((directory, At(9004)), (Voter(4).DirectoryId, Voter(4).Listeners.Single()));

        // One that names the voter's, or none, changes the endpoints and leaves the directory.
        Assert.Equal(VoterChangeOutcome.Done, (await leader.UpdateVoterAsync(4, directory, [At(9014)], Bound, ct)).Outcome);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.UpdateVoterAsync(4, Guid.Empty, [At(9024)], Bound, ct)).Outcome);
        Assert.Equal((directory, At(9024)), (Voter(4).DirectoryId, Voter(4).Listeners.Single()));

        // A voter of the configuration is in the voter set without a directory, and gets the one it names.
        Assert.Equal(Guid.Empty, Voter(2).DirectoryId);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.UpdateVoterAsync(2, other, [At(9002)], Bound, ct)).Outcome);
        Assert.Equal(other, Voter(2).DirectoryId);
    }

    [Fact]
    public async Task WhatANodeSaysOfItselfIsWrittenOnlyWhereItsEntrySaysSomethingElse()
    {
        // #356: a voter is heard before it holds the log, so it cannot look at its entry. The leader does.
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var directory = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");
        static VoterChange At(int node, Guid directory, int port) => OwnVoterEntry.Statement(node, directory, $"node-{node}", port);

        // The log names no voters yet, and is given none for this.
        var before = await leader.ChangeVoterAsync(At(2, directory, 9002), ct);
        Assert.Equal(VoterChangeOutcome.Done, before.Outcome);
        Assert.NotNull(before.Message);
        Assert.Null(leader.VotersOfLog);

        var controller = new RaftListener { Name = "CONTROLLER", Host = "node-4", Port = 9093 };
        var replication = new RaftListener { Name = "REPLICATION", Host = "node-4", Port = 9004 };
        Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(4, directory, [replication, controller], Bound, ct)).Outcome);
        var sequence = leader.VotersOfLog!.ConfigurationSequence;

        // As the entry has it, and from a node that is none of the voters: done, and nothing written.
        foreach (var statement in new[] { At(4, directory, 9004), At(9, directory, 9009) })
        {
            var kept = await leader.ChangeVoterAsync(statement, ct);
            Assert.Equal(VoterChangeOutcome.Done, kept.Outcome);
            Assert.NotNull(kept.Message);
            Assert.Equal(sequence, leader.VotersOfLog!.ConfigurationSequence);
        }

        // Moved: the entry follows and keeps the listener the node said nothing of.
        var moved = await leader.ChangeVoterAsync(At(4, directory, 9014), ct);
        Assert.Equal((VoterChangeOutcome.Done, null), (moved.Outcome, moved.Message));
        var entry = leader.VotersOfLog!.Voters.Single(v => v.NodeId == 4);
        Assert.Equal([replication with { Port = 9014 }, controller], entry.Listeners);

        // Another node under the voter's id does not take its entry.
        var other = await leader.ChangeVoterAsync(At(4, Guid.Parse("7c9e6679-7425-40de-944b-e07fc1f90ae7"), 9024), ct);
        Assert.Equal(VoterChangeOutcome.VoterNotFound, other.Outcome);
        Assert.Equal(9014, leader.VotersOfLog!.Voters.Single(v => v.NodeId == 4).Listeners[0].Port);
    }

    [Fact]
    public async Task AChangeThatDoesNotFitIsRefusedWithItsReason()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var follower = _network.Nodes.Values.First(n => n.NodeId != leader.NodeId && n.NodeId != 4);

        Assert.Equal(VoterChangeOutcome.DuplicateVoter, (await leader.AddVoterAsync(2, Guid.Empty, [], Bound, ct)).Outcome);
        Assert.Equal(VoterChangeOutcome.VoterNotFound, (await leader.RemoveVoterAsync(4, Bound, ct)).Outcome);
        Assert.Equal(VoterChangeOutcome.VoterNotFound, (await leader.UpdateVoterAsync(4, Guid.Empty, [], Bound, ct)).Outcome);

        // A node the leader does not send the log to cannot catch up, and is not waited for.
        var unknown = await leader.AddVoterAsync(9, Guid.Empty, [], Bound, ct);
        Assert.Equal(VoterChangeOutcome.TimedOut, unknown.Outcome);

        // And a follower says who leads.
        var notLeader = await follower.AddVoterAsync(4, Guid.Empty, [], Bound, ct);
        Assert.Equal(VoterChangeOutcome.NotLeader, notLeader.Outcome);
        Assert.Equal(leader.NodeId, notLeader.LeaderId);

        Assert.All(_network.Nodes.Values, n => Assert.Null(n.VotersOfLog));
    }

    [Fact]
    public async Task ALeaderThatHasNotCommittedInItsTermTakesNoChange()
    {
        // Only once an entry of its own term is committed does a leader know which voters it is changing. Its peers
        // elect it and answer none of its entries, so nothing of its term commits.
        var ct = TestContext.Current.CancellationToken;
        await using var leader = NewNode(1, new ElectsAndFallsSilent());
        await leader.StartAsync(ct);
        leader.CampaignNow();
        Assert.True(await leader.WaitForLeadershipAsync(Bound), "the node never led");

        var refused = await leader.AddVoterAsync(4, Guid.Empty, [], Bound, ct);

        Assert.Equal(VoterChangeOutcome.TimedOut, refused.Outcome);
        Assert.Equal("The leader has not committed an entry of its term yet.", refused.Message);
    }

    [Fact]
    public async Task AVoterThatIsRemovedFollowsTheLogWithoutASay()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var removed = _network.Nodes.Keys.First(id => id != leader.NodeId && id != 4);
        var kept = new[] { 1, 2, 3 }.Where(id => id != removed).ToArray();

        Assert.Equal(VoterChangeOutcome.Done, (await leader.RemoveVoterAsync(removed, Bound, ct)).Outcome);

        await _network.UntilAsync(() => _network.Nodes.Values.All(n => VotersOf(n)?.SequenceEqual(kept) == true), ct);
        var quorum = leader.DescribeQuorum(DateTimeOffset.UtcNow);
        Assert.NotNull(quorum);
        Assert.Equal(kept, quorum.Voters.Select(v => v.NodeId));
        Assert.Equal(new[] { removed, 4 }.Order(), quorum.Observers.Select(o => o.NodeId));

        // The two that are left decide alone: an entry commits with the removed node silent.
        _network.Hold(removed);
        var index = await leader.ProposeAsync(MetadataCommandType.Noop, [7], ct);
        Assert.True(await leader.WaitForCommitAsync(index, Bound, ct));
    }

    [Fact]
    public async Task ALeaderThatRemovesItselfStepsDownAndAnotherVoterLeads()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var kept = new[] { 1, 2, 3 }.Where(id => id != leader.NodeId).ToArray();

        var removed = await leader.RemoveVoterAsync(leader.NodeId, Bound, ct);

        Assert.Equal(VoterChangeOutcome.Done, removed.Outcome);
        Assert.False(leader.IsLeader);
        _network.Nodes[kept[0]].CampaignNow();
        var next = await _network.WaitForLeaderAsync(ct);
        Assert.Contains(next.NodeId, kept);
        Assert.Equal(kept, VotersOf(next));

        // It has no say any more: an entry of the new leader commits, and it does not lead again.
        var index = await next.ProposeAsync(MetadataCommandType.Noop, [7], ct);
        Assert.True(await next.WaitForCommitAsync(index, Bound, ct));
        Assert.False(leader.IsLeader);
    }

    [Fact]
    public async Task AChangeThatIsNotCommittedHoldsUpTheNextAndIsCutOffByANewLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var followers = new[] { 1, 2, 3 }.Where(id => id != leader.NodeId).ToArray();

        // The two other voters are cut off: the new voter set is in the leader's log and in node 4's, which is
        // two of four. They hold the same log when they are: the one that campaigns below needs the other's vote.
        Assert.True(await leader.WaitForReplicationAsync(leader.LastLogIndex, followers, Bound, ct));
        foreach (var follower in followers)
            _network.Cut(follower);
        var uncommitted = await leader.AddVoterAsync(4, Guid.Empty, [], Short, ct);
        Assert.Equal(VoterChangeOutcome.TimedOut, uncommitted.Outcome);
        Assert.Equal([1, 2, 3, 4], VotersOf(leader)!); // in force where it is appended, committed or not

        // No second change while the first is open.
        var second = await leader.RemoveVoterAsync(followers[0], Short, ct);
        Assert.Equal(VoterChangeOutcome.TimedOut, second.Outcome);
        Assert.Equal("The last change of the voters is not committed yet.", second.Message);

        // The leader and node 4, the two that hold the new voter set, are cut off — node 4 could be elected by it
        // and commit it, which is as right an outcome and not this test's. The two others elect one of them by the
        // voters they know, and its log has no such entry: node 4's and the old leader's are cut off when they hear
        // from the new one.
        _network.Cut(leader.NodeId);
        _network.Cut(4);
        foreach (var follower in followers)
            _network.Mend(follower);
        _network.Nodes[followers[0]].CampaignNow();
        var next = await _network.WaitForLeaderAsync(ct, among: followers);
        var index = await next.ProposeAsync(MetadataCommandType.Noop, [7], ct);
        Assert.True(await next.WaitForCommitAsync(index, Bound, ct));

        _network.Mend(leader.NodeId);
        _network.Mend(4);
        await _network.UntilAsync(
            () => leader.LeaderId == next.NodeId && _network.Nodes.Values.All(n => n.VotersOfLog is null), ct);
        Assert.Equal(VoterChangeOutcome.Done, (await next.AddVoterAsync(4, Guid.Empty, [], Bound, ct)).Outcome);
    }

    [Fact]
    public async Task ANodeThatHasNotHeardThatItIsAVoterGivesItsVote()
    {
        // Found by the chaos run of #343. Node 4 holds all the leader has and is cut off; the three voters add it
        // without it, and remove one of them: the voters are the leader, one follower and node 4, which goes by the
        // configured three. When the leader falls silent the follower needs node 4's vote, and a node that refused
        // because it was no voter by its own log left the quorum without a leader for good.
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var followers = new[] { 1, 2, 3 }.Where(id => id != leader.NodeId).ToArray();
        Assert.True(await leader.WaitForReplicationAsync(leader.LastLogIndex, [4], Bound, ct));
        _network.Cut(4);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(4, Guid.Empty, [], Bound, ct)).Outcome);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.RemoveVoterAsync(followers[0], Bound, ct)).Outcome);
        Assert.Null(_network.Nodes[4].VotersOfLog);

        _network.Cut(leader.NodeId);
        _network.Mend(4);
        _network.Nodes[followers[1]].CampaignNow();

        var next = await _network.WaitForLeaderAsync(ct, among: [followers[1], 4]);
        Assert.Equal(followers[1], next.NodeId);
        var voters = new[] { leader.NodeId, followers[1], 4 }.Order().ToArray();
        await _network.UntilAsync(() => VotersOf(_network.Nodes[4])?.SequenceEqual(voters) == true, ct);
    }

    [Fact]
    public async Task ALeaderWhoseRemovalCommitsAfterItsRequesterGaveUpStepsDown()
    {
        // Found with the chaos run of #343. The step down was the requester's, after its wait for the commit: a
        // removal that committed after the requester's time was over left a leader that was no voter, for as long as
        // it ran. The peers elect node 1 and answer its entries until the test has them wait.
        var ct = TestContext.Current.CancellationToken;
        var peers = new AnswersWhenLet();
        await using var leader = NewNode(1, peers);
        var stoodDown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var led = false;
        leader.LeadershipChanged += now =>
        {
            if (now.IsLeader)
                led = true;
            else if (led)
                stoodDown.TrySetResult();
        };
        await leader.StartAsync(ct);
        leader.CampaignNow();
        Assert.True(await leader.WaitForLeadershipAsync(Bound), "the node never led");
        var index = await leader.ProposeAsync(MetadataCommandType.Noop, [1], ct);
        Assert.True(await leader.WaitForCommitAsync(index, Bound, ct));

        peers.Wait();
        var gaveUp = await leader.RemoveVoterAsync(1, Short, ct);
        Assert.Equal(VoterChangeOutcome.TimedOut, gaveUp.Outcome);
        Assert.True(leader.IsLeader);

        peers.Let();

        await stoodDown.Task.WaitAsync(Bound, ct);
        Assert.False(leader.IsLeader);
        Assert.Equal([2, 3], VotersOf(leader)!);
    }

    [Fact]
    public async Task ANodeThatRestartsHasTheVotersOfItsLog()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(4, Guid.Empty, [], Bound, ct)).Outcome);
        await _network.UntilAsync(() => VotersOf(_network.Nodes[4]) is [1, 2, 3, 4], ct);

        // Node 4 again, on what it wrote, configured as it was: with voters 1, 2 and 3.
        await _network.Nodes[4].DisposeAsync();
        await using var restarted = NewNode(4, new Idle());
        await restarted.LoadAsync(ct);

        Assert.Equal([1, 2, 3, 4], VotersOf(restarted)!);
    }

    [Fact]
    public void AVoterSetIsReadAsItWasWritten()
    {
        var written = new RaftConfiguration
        {
            ConfigurationSequence = 3,
            Voters =
            [
                new RaftVoter { NodeId = 1, DirectoryId = Guid.Empty, Listeners = [] },
                new RaftVoter
                {
                    NodeId = 4,
                    DirectoryId = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"),
                    Listeners = [new RaftListener { Name = "REPLICATION", Host = "node-4", Port = 65000 }],
                },
            ],
        };

        var read = VoterSetEntry.Decode(VoterSetEntry.Encode(written));

        Assert.Equal(3, read.ConfigurationSequence);
        Assert.Equal([1, 4], read.Voters.Select(v => v.NodeId));
        Assert.Equal(written.Voters[1].DirectoryId, read.Voters[1].DirectoryId);
        Assert.Equal(written.Voters[1].Listeners.Single(), read.Voters[1].Listeners.Single());
        Assert.Throws<InvalidDataException>(() => VoterSetEntry.Decode([9, 9]));
    }

    [Fact]
    public async Task ARemovalThatNamesAnotherDirectoryThanTheVotersIsRefused()
    {
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        var directory = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");
        Assert.Equal(VoterChangeOutcome.Done, (await leader.AddVoterAsync(4, directory, [], Bound, ct)).Outcome);

        // Kafka names the directory with the node: another one is another voter, which is not there.
        var other = await leader.RemoveVoterAsync(4, Bound, ct, Guid.Parse("7c9e6679-7425-40de-944b-e07fc1f90ae7"));
        Assert.Equal(VoterChangeOutcome.VoterNotFound, other.Outcome);

        // A voter of the configuration has no directory id, and a request that names none means the node.
        Assert.Equal(VoterChangeOutcome.Done, (await leader.RemoveVoterAsync(4, Bound, ct, directory)).Outcome);
    }

    [Fact]
    public async Task AnAdditionThatDoesNotWaitForItsCommitIsAnsweredOnceItIsWritten()
    {
        // AddRaftVoter's AckWhenCommitted = false. The other voters are cut off, so the new voter set cannot commit.
        var ct = TestContext.Current.CancellationToken;
        var leader = await StartedAsync(ct);
        foreach (var follower in new[] { 1, 2, 3 }.Where(id => id != leader.NodeId))
            _network.Cut(follower);

        var change = new VoterChange(VoterChangeKind.Add, 4, Guid.Empty, [], Bound, AwaitCommit: false);
        var written = await leader.ChangeVoterAsync(change, ct);

        Assert.Equal(VoterChangeOutcome.Done, written.Outcome);
        Assert.Equal([1, 2, 3, 4], VotersOf(leader)!);
    }

    [Fact]
    public void AChangeAndItsAnswerCrossBetweenBrokersAsTheyWere()
    {
        var change = new VoterChange(
            VoterChangeKind.Add,
            4,
            Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"),
            [new RaftListener { Name = "CONTROLLER", Host = "node-4.example", Port = 65000 }],
            TimeSpan.FromSeconds(7),
            AwaitCommit: false);

        var payload = new VoterChangePayload(change);
        var buffer = new byte[payload.EstimateSize()];
        var writer = new SurgewavePayloadWriter(buffer);
        payload.Write(ref writer);
        Assert.Equal(buffer.Length, writer.Position);
        var reader = new SurgewavePayloadReader(buffer);
        var read = VoterChangePayload.Read(ref reader).Change;

        Assert.Equal(
            (change.Kind, change.NodeId, change.DirectoryId, change.Timeout, change.AwaitCommit),
            (read.Kind, read.NodeId, read.DirectoryId, read.Timeout, read.AwaitCommit));
        Assert.Equal(change.Listeners, read.Listeners);

        foreach (var result in new[]
        {
            new VoterChangeResult(VoterChangeOutcome.Done, null, 2, 9),
            new VoterChangeResult(VoterChangeOutcome.DuplicateVoter, "Node 4 is a voter already.", 2, 9),
        })
        {
            var answer = new VoterChangeResponsePayload(result);
            var answerBuffer = new byte[answer.EstimateSize()];
            var answerWriter = new SurgewavePayloadWriter(answerBuffer);
            answer.Write(ref answerWriter);
            var answerReader = new SurgewavePayloadReader(answerBuffer);
            Assert.Equal(result, VoterChangeResponsePayload.Read(ref answerReader).Result);
        }
    }

    // The voters a node goes by, where its log names them.
    private static int[]? VotersOf(RaftNode node) => node.VotersOfLog?.Voters.Select(v => v.NodeId).Order().ToArray();

    // Four nodes with a leader that has committed an entry of its term, which is when it takes a change. Node 1 is
    // told to campaign, as every node that is to lead in these tests: no election timer runs out in them.
    private async Task<RaftNode> StartedAsync(CancellationToken ct)
    {
        await _network.StartAsync([1, 2, 3, 4], NewNode, ct);
        _network.Nodes[1].CampaignNow();
        var leader = await _network.WaitForLeaderAsync(ct);
        var index = await leader.ProposeAsync(MetadataCommandType.Noop, [1], ct);
        Assert.True(await leader.WaitForCommitAsync(index, Bound, ct));
        return leader;
    }

    private RaftNode NewNode(int id, IRaftTransport transport)
    {
        var config = new ClusteringConfig
        {
            BrokerId = id,
            // No election by a timer: the test tells a node to campaign (RaftNode.CampaignNow). With timeouts of
            // 100 ms a stall of the machine cost the leader its office in the middle of a test (#348).
            RaftElectionTimeoutMinMs = 600_000,
            RaftElectionTimeoutMaxMs = 600_001,
            RaftHeartbeatIntervalMs = 25,
            // A leader whose voters are held is to stay leader: the test says when it falls silent.
            RaftIsolationTimeoutMs = 600_000,
            RaftPeerDiscoveryTimeoutSeconds = 0,
            RaftDataDirectory = Path.Combine(_directory, id.ToString(System.Globalization.CultureInfo.InvariantCulture)),
        };
        return new RaftNode(
            new Told(id, _network.Log),
            config,
            new RaftPersistence(NullLogger<RaftPersistence>.Instance, config),
            transport,
            new NoOpStateMachine(),
            new FixedVoterSet([1, 2, 3]));
    }

    public async ValueTask DisposeAsync()
    {
        await _network.DisposeAsync();
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a node still holding its log file is not a failure */ }
    }

    private sealed class NoOpStateMachine : IRaftStateMachine
    {
        public void Apply(RaftLogEntry entry) { }

        public Task<byte[]> CreateSnapshotAsync(CancellationToken ct) => Task.FromResult(Array.Empty<byte>());

        public Task RestoreFromSnapshotAsync(byte[] snapshot, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class FixedVoterSet(IReadOnlyList<int> voterIds) : IRaftVoterSet
    {
        public IReadOnlyList<int> VoterIds { get; } = voterIds;

        public int Majority => (VoterIds.Count / 2) + 1;
    }

    // A node's log lines, kept for the message of a wait that was not reached.
    private sealed class Told(int node, ConcurrentQueue<string> lines) : ILogger<RaftNode>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => lines.Enqueue($"{DateTimeOffset.UtcNow:mm:ss.fff} node {node}: {formatter(state, exception)}");
    }

    // Peers that grant every pre-vote and vote and answer no entries.
    private sealed class ElectsAndFallsSilent : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [2, 3, 4];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, true));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => Task.FromResult(new RequestVoteResponse(request.Term, true));

        public async Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
        {
            await new TaskCompletionSource().Task.WaitAsync(ct).ConfigureAwait(false); // answered never
            throw new InvalidOperationException("unreachable");
        }
    }

    // Peers that grant every pre-vote and vote and hold every entry they are sent, answering at once or, while the
    // test has them wait, when it lets them.
    private sealed class AnswersWhenLet : IRaftTransport
    {
        private volatile TaskCompletionSource? _waiting;

        public void Wait() => _waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Let() => Interlocked.Exchange(ref _waiting, null)?.TrySetResult();

        public IReadOnlyList<int> GetPeerIds() => [2, 3];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct)
            => Task.FromResult(new PreVoteResponse(request.ProposedTerm - 1, true));

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct)
            => Task.FromResult(new RequestVoteResponse(request.Term, true));

        public async Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct)
        {
            if (_waiting is { } waiting)
                await waiting.Task.WaitAsync(ct).ConfigureAwait(false);
            return new AppendEntriesResponse(request.Term, true, request.PrevLogIndex + request.Entries.Length);
        }
    }

    // A node that is only loaded reaches nobody.
    private sealed class Idle : IRaftTransport
    {
        public IReadOnlyList<int> GetPeerIds() => [];

        public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(false);

        public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) => throw new NotSupportedException();

        public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) => throw new NotSupportedException();

        public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) => throw new NotSupportedException();
    }

    /// <summary>
    /// Nodes that reach each other in memory. A held node's calls, to it and from it, wait until it is released, as
    /// a node that has fallen silent; a node that is cut off loses them, as one behind a broken link.
    /// </summary>
    private sealed class Network : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<int, TaskCompletionSource> _held = new();
        private readonly ConcurrentDictionary<int, bool> _cut = new();

        public ConcurrentDictionary<int, RaftNode> Nodes { get; } = new();

        // What the nodes logged, for the message of a wait that was not reached.
        public ConcurrentQueue<string> Log { get; } = new();

        // Signalled whenever a node answered, which is when anything a test waits for may have changed.
        private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task StartAsync(int[] ids, Func<int, IRaftTransport, RaftNode> create, CancellationToken ct)
        {
            foreach (var id in ids)
                Nodes[id] = create(id, new Transport(this, id, [.. ids.Where(p => p != id)]));
            foreach (var node in Nodes.Values)
                await node.StartAsync(ct);
        }

        public void Hold(int id) => _held[id] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release(int id)
        {
            if (_held.TryRemove(id, out var held))
                held.TrySetResult();
        }

        public void Cut(int id)
        {
            lock (_cut)
                _cut[id] = true;
        }

        public void Mend(int id)
        {
            lock (_cut)
                _cut.TryRemove(id, out _);
            Changed();
        }

        // Whether a message gets from one node to the other, asked of both ends at one moment: asked of the sender
        // first and of the receiver later, a message of a leader that was cut off in between, to a follower that
        // was mended in between, went over a link that was open at no time (#348).
        private void ThrowIfCut(int from, int to)
        {
            lock (_cut)
            {
                if (_cut.ContainsKey(from))
                    throw new RaftTransportException($"node {from} is cut off");
                if (_cut.ContainsKey(to))
                    throw new RaftTransportException($"node {to} is cut off");
            }
        }

        public async Task UntilAsync(Func<bool> reached, CancellationToken ct)
        {
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
            bounded.CancelAfter(Bound);
            while (true)
            {
                var changed = Volatile.Read(ref _changed);
                if (reached())
                    return;
                try
                {
                    await changed.Task.WaitAsync(bounded.Token);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    throw new TimeoutException("not reached: " + string.Join("; ", Nodes.Values.Select(n =>
                        $"node {n.NodeId} term {n.CurrentTerm} leader {n.LeaderId?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"}"
                        + $"{(n.IsLeader ? " (leader)" : "")} voters {(VotersOf(n) is { } v ? string.Join(",", v) : "configured")}"))
                        + Environment.NewLine + string.Join(Environment.NewLine, Log));
                }
            }
        }

        // A leader that the nodes asked for follow: every node that is neither held nor cut off, or those named.
        public async Task<RaftNode> WaitForLeaderAsync(CancellationToken ct, int[]? among = null)
        {
            RaftNode? leader = null;
            await UntilAsync(() =>
            {
                var asked = Nodes.Values.Where(n => among?.Contains(n.NodeId) ?? (!_held.ContainsKey(n.NodeId) && !_cut.ContainsKey(n.NodeId))).ToList();
                leader = asked.FirstOrDefault(n => n.IsLeader && asked.All(o => o.LeaderId == n.NodeId && o.CurrentTerm == n.CurrentTerm));
                return leader is not null;
            }, ct);
            return leader!;
        }

        private void Changed() =>
            Interlocked.Exchange(ref _changed, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();

        private async Task<T> CallAsync<T>(int to, Func<RaftNode, Task<T>> call, CancellationToken ct)
        {
            if (_held.TryGetValue(to, out var held))
                await held.Task.WaitAsync(ct);
            try
            {
                return await call(Nodes[to]);
            }
            finally
            {
                Changed();
            }
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var id in _held.Keys)
                Release(id);
            foreach (var node in Nodes.Values)
                await node.DisposeAsync();
        }

        private sealed class Transport(Network network, int self, int[] peers) : IRaftTransport
        {
            public IReadOnlyList<int> GetPeerIds() => peers;

            public Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct) => Task.FromResult(true);

            public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) =>
                FromSelf(peerId, () => network.CallAsync(peerId, n => n.HandlePreVoteAsync(request, ct), ct), ct);

            public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
                FromSelf(peerId, () => network.CallAsync(peerId, n => n.HandleRequestVoteAsync(request, ct), ct), ct);

            public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) =>
                FromSelf(peerId, () => network.CallAsync(peerId, n => n.HandleAppendEntriesAsync(request, ct), ct), ct);

            // A held node sends nothing until it is released, a node that is cut off nothing at all.
            private async Task<T> FromSelf<T>(int to, Func<Task<T>> send, CancellationToken ct)
            {
                network.ThrowIfCut(self, to);
                if (network._held.TryGetValue(self, out var held))
                    await held.Task.WaitAsync(ct);
                return await send();
            }
        }
    }
}
