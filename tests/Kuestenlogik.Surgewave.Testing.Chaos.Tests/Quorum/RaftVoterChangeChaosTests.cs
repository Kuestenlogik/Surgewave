using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing.Chaos.Quorum;
using Xunit;

namespace Kuestenlogik.Surgewave.Testing.Chaos.Tests.Quorum;

/// <summary>
/// The voters of the metadata log change while links break and nodes fail (#343): whatever the outcome of a change,
/// a term has one leader, the nodes apply one log, what was acknowledged stays, and the voters change one at a time.
/// </summary>
/// <remarks>
/// Five nodes in memory: 1, 2 and 3 vote, 4 and 5 follow the log. Each test ends by healing every fault, waiting
/// until the nodes hold one log, and handing what was seen to <see cref="RaftSafetyChecker"/>.
/// </remarks>
[Trait("Category", TestCategories.Integration)]
public sealed class RaftVoterChangeChaosTests : IAsyncDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Short = TimeSpan.FromMilliseconds(300);

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-raft-chaos-" + Guid.NewGuid().ToString("N"));
    private RaftChaosQuorum? _quorum;

    [Fact]
    public async Task AVoterIsAddedWhileAPartitionHeals()
    {
        var ct = TestContext.Current.CancellationToken;
        var quorum = await StartedAsync(ct);
        await ReadyLeaderAsync(quorum, ct);

        // Node 4 is cut off and the log moves on without it: it cannot be added before it has caught up.
        var cutOff = quorum.Isolate(4);
        await ProposedAsync(quorum, ct);
        await using (quorum.StartLoad())
        {
            var adding = quorum.AddVoterAsync(4, Bound, ct);
            Assert.False(adding.IsCompleted);

            cutOff.Heal();
            Assert.Equal(VoterChangeOutcome.Done, (await adding).Outcome);

            // And with a voter cut off, the four that are left add the fifth.
            var follower = quorum.Running.First(n => !n.IsLeader && n.NodeId <= 3).NodeId;
            using (quorum.Isolate(follower))
                Done(await ChangedAsync(quorum, q => q.AddVoterAsync(5, Bound, ct)));
        }

        await SettledAndSafeAsync(quorum, ct);
        Assert.All(quorum.Running, n => Assert.Equal([1, 2, 3, 4, 5], VotersOf(n)));
    }

    [Fact]
    public async Task ALeaderFailsWhileAChangeIsOpen()
    {
        var ct = TestContext.Current.CancellationToken;
        var quorum = await StartedAsync(ct);
        var leader = await ReadyLeaderAsync(quorum, ct);
        var followers = new[] { 1, 2, 3 }.Where(id => id != leader.NodeId).ToArray();

        // The two other voters do not hear the leader: the new voter set is written by the leader and reaches
        // node 4, which is two of four, and the leader fails with it uncommitted.
        foreach (var follower in followers)
            quorum.Cut(leader.NodeId, follower);
        var written = await quorum.ChangeVoterAsync(new VoterChange(VoterChangeKind.Add, 4, Guid.Empty, [], Bound, AwaitCommit: false), ct);
        Assert.Equal(VoterChangeOutcome.Done, written.Outcome);
        await quorum.CrashAsync(leader.NodeId);
        quorum.Heal();

        // Either the two elect one of them, whose log cuts the change off, or node 4 is elected with their votes and
        // commits it. Both are right, and the quorum goes on either way.
        var next = await ReadyLeaderAsync(quorum, ct);
        Assert.NotEqual(leader.NodeId, next.NodeId);

        await quorum.RestartAsync(leader.NodeId, ct);
        await SettledAndSafeAsync(quorum, ct);

        // The nodes agree on the voters, and the next change is taken.
        var voters = VotersOf(quorum.Running.First());
        Assert.All(quorum.Running, n => Assert.Equal(voters, VotersOf(n)));
        var then = voters.Contains(4)
            ? await ChangedAsync(quorum, q => q.RemoveVoterAsync(4, Bound, ct))
            : await ChangedAsync(quorum, q => q.AddVoterAsync(4, Bound, ct));
        Assert.Equal(VoterChangeOutcome.Done, then.Outcome);
        await SettledAndSafeAsync(quorum, ct);
    }

    [Fact]
    public async Task TheLeaderIsRemovedUnderLoad()
    {
        var ct = TestContext.Current.CancellationToken;
        var quorum = await StartedAsync(ct);
        var leader = await ReadyLeaderAsync(quorum, ct);

        await using (var load = quorum.StartLoad())
        {
            await quorum.UntilAsync(() => load.Acknowledged >= 10, ct);

            Assert.Equal(VoterChangeOutcome.Done, (await quorum.RemoveVoterAsync(leader.NodeId, Bound, ct)).Outcome);

            // Another voter leads, and the load goes on with it.
            var next = await quorum.WaitForLeaderAsync(ct);
            Assert.NotEqual(leader.NodeId, next.NodeId);
            var before = load.Acknowledged;
            await quorum.UntilAsync(() => load.Acknowledged >= before + 10, ct);
        }

        await SettledAndSafeAsync(quorum, ct);
        var kept = new[] { 1, 2, 3 }.Where(id => id != leader.NodeId).ToArray();
        Assert.All(quorum.Running, n => Assert.Equal(kept, VotersOf(n)));
    }

    [Fact]
    public async Task AVoterIsAddedAndRemovedOverAndOverUnderLoad()
    {
        var ct = TestContext.Current.CancellationToken;
        var quorum = await StartedAsync(ct);
        await ReadyLeaderAsync(quorum, ct);

        await using (quorum.StartLoad())
        {
            for (var round = 0; round < 5; round++)
            {
                Done(await ChangedAsync(quorum, q => q.AddVoterAsync(4, Bound, ct)));
                Done(await ChangedAsync(quorum, q => q.AddVoterAsync(5, Bound, ct)));
                Done(await ChangedAsync(quorum, q => q.RemoveVoterAsync(4, Bound, ct)));
                Done(await ChangedAsync(quorum, q => q.RemoveVoterAsync(5, Bound, ct)));
            }
        }

        await SettledAndSafeAsync(quorum, ct);
        Assert.All(quorum.Running, n => Assert.Equal([1, 2, 3], VotersOf(n)));
        Assert.Equal(20, quorum.Observations.VoterChanges.Count);
    }

    /// <summary>
    /// Steps drawn by <paramref name="seed"/>: a node cut off, a node crashed, the faults healed, a voter added or
    /// removed with a short time to do it in — one after another, under load. The seed fixes the steps, not when the
    /// nodes hear of each other, so a seed that failed is a place to look and not a replay.
    /// </summary>
    /// <param name="snapshots">
    /// Whether the nodes take a snapshot every few entries (#354), so that a node that was away finds the entries it needs
    /// gone and one that starts has its log and its voters from a snapshot.
    /// </param>
    [Theory]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(3, false)]
    [InlineData(4, false)]
    [InlineData(5, false)]
    [InlineData(6, false)]
    [InlineData(1, true)]
    [InlineData(2, true)]
    [InlineData(3, true)]
    [InlineData(4, true)]
    [InlineData(5, true)]
    [InlineData(6, true)]
    public async Task VotersChangeWhileLinksBreakAndNodesFail(int seed, bool snapshots)
    {
        var ct = TestContext.Current.CancellationToken;
        var quorum = await StartedAsync(ct, snapshots);
        await ReadyLeaderAsync(quorum, ct);
        var random = new Random(seed);
        var steps = new List<string>();
        int? crashed = null;

        await using (quorum.StartLoad())
        {
            for (var step = 0; step < 40; step++)
            {
                var node = quorum.NodeIds[random.Next(quorum.NodeIds.Count)];
                switch (random.Next(6))
                {
                    case 0:
                        steps.Add($"isolate {node}");
                        quorum.Isolate(node);
                        break;
                    case 1:
                        steps.Add("heal");
                        quorum.Heal();
                        break;
                    case 2 when crashed is null:
                        steps.Add($"crash {node}");
                        await quorum.CrashAsync(node);
                        crashed = node;
                        break;
                    case 2:
                        steps.Add($"restart {crashed}");
                        await quorum.RestartAsync(crashed.Value, ct);
                        crashed = null;
                        break;
                    case 3:
                        steps.Add($"add {node}: {(await quorum.AddVoterAsync(node, Short, ct)).Outcome}");
                        break;
                    case 4:
                        steps.Add($"remove {node}: {(await quorum.RemoveVoterAsync(node, Short, ct)).Outcome}");
                        break;
                    default:
                        steps.Add($"propose: {await quorum.ProposeAsync(ct)}");
                        break;
                }
            }
        }

        try
        {
            await quorum.SettleAsync(ct);
        }
        catch (TimeoutException ex)
        {
            Assert.Fail($"Seed {seed} did not settle after: {string.Join(", ", steps)}{Environment.NewLine}{ex.Message}");
        }

        var result = new RaftSafetyChecker().Check(quorum.Observations);
        Assert.True(result.IsValid, $"Seed {seed}, steps: {string.Join(", ", steps)}{Environment.NewLine}{result.Describe()}");
        if (!snapshots)
            return;

        // However little got through the faults: every node has a snapshot in the place of its first entries by now.
        for (var proposal = 0; proposal < 10; proposal++)
            await ProposedAsync(quorum, ct);
        await quorum.UntilAsync(() => quorum.Running.All(n => n.LogStartIndex > 1), ct);
    }

    private static int[] VotersOf(RaftNode node) =>
        node.VotersOfLog is { } voters ? [.. voters.Voters.Select(v => v.NodeId).Order()] : [1, 2, 3];

    private async Task<RaftChaosQuorum> StartedAsync(CancellationToken ct, bool snapshots = false) =>
        _quorum = await RaftChaosQuorum.StartAsync(
            new RaftChaosOptions
            {
                Voters = [1, 2, 3],
                Observers = [4, 5],
                DataDirectory = _directory,
                Configure = snapshots ? static config => (config.RaftSnapshotEntries, config.RaftSnapshotRetainedEntries) = (7, 3) : null,
            },
            ct);

    // A leader that has committed an entry of its term, which is when it takes a change of the voters.
    private static async Task<RaftNode> ReadyLeaderAsync(RaftChaosQuorum quorum, CancellationToken ct)
    {
        while (true)
        {
            var leader = await quorum.WaitForLeaderAsync(ct);
            if (await quorum.ProposeAsync(ct))
                return leader;
        }
    }

    private static async Task ProposedAsync(RaftChaosQuorum quorum, CancellationToken ct)
    {
        while (!await quorum.ProposeAsync(ct))
            await quorum.WaitForLeaderAsync(ct);
    }

    // As a client does it. The leader that was ready may have lost its office by the time it is asked, or while
    // the change runs: the request then finds no leader, or one of a later term that has not committed in it yet
    // and says so at once. The client reads the voters from the leader there is then: where they are the ones
    // from before, nothing came of the request and it is asked again; where they are others, the change is made.
    private static async Task<VoterChangeResult> ChangedAsync(RaftChaosQuorum quorum, Func<RaftChaosQuorum, Task<VoterChangeResult>> change)
    {
        var ct = TestContext.Current.CancellationToken;
        while (true)
        {
            var asked = await ReadyLeaderAsync(quorum, ct);
            var (term, before) = (asked.CurrentTerm, VotersOf(asked));

            var result = await change(quorum);
            var officeEnded = result.Outcome == VoterChangeOutcome.NotLeader
                || (result.Outcome == VoterChangeOutcome.TimedOut && result.LeaderEpoch != term);
            if (!officeEnded)
                return result;

            var leader = await ReadyLeaderAsync(quorum, ct);
            if (!VotersOf(leader).SequenceEqual(before))
                return new VoterChangeResult(VoterChangeOutcome.Done, result.Message, leader.NodeId, leader.CurrentTerm);
        }
    }

    // With what the leader said: an outcome alone does not tell why a change was not made.
    private static void Done(VoterChangeResult result) =>
        Assert.True(result.Outcome == VoterChangeOutcome.Done, $"{result.Outcome} in term {result.LeaderEpoch} from {result.LeaderId}: {result.Message}");

    private static async Task SettledAndSafeAsync(RaftChaosQuorum quorum, CancellationToken ct)
    {
        await quorum.SettleAsync(ct);
        var result = new RaftSafetyChecker().Check(quorum.Observations);
        Assert.True(result.IsValid, result.Describe());
    }

    public async ValueTask DisposeAsync()
    {
        if (_quorum is not null)
            await _quorum.DisposeAsync();
        try { if (Directory.Exists(_directory)) Directory.Delete(_directory, recursive: true); }
        catch (IOException) { /* a node still holding its log file is not a failure */ }
    }
}
