using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// Which broker the controller holds to be stalled, from the ISRs alone (#238): the one that gets on with nobody where
/// the others do, and no broker of a quiet partition.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ReplicationProgressTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(20);

    private readonly ClusterState _state = new();
    private readonly ManualTime _time = new();
    private readonly HashSet<int> _down = [];
    private readonly ReplicationProgress _progress;

    public ReplicationProgressTests()
    {
        _progress = new ReplicationProgress(_state, id => !_down.Contains(id), Patience, _time);
    }

    [Fact]
    public void AFollowerInSyncWithNobodyIsStalled_WhereOthersKeepUp()
    {
        Partition(0, leader: 1, replicas: [1, 2, 3], isr: [1, 2]);
        Partition(1, leader: 2, replicas: [2, 3, 1], isr: [2, 1]);
        // It leads as well, and the others fetch from it: that is no progress of its own.
        Partition(2, leader: 3, replicas: [3, 1, 2], isr: [3, 1, 2]);

        Assert.Equal([3], StalledAfter(Patience));
    }

    [Fact]
    public void ALeaderNobodyIsInSyncWithIsStalled_WhereItsFollowersKeepUpWithOthers()
    {
        Partition(0, leader: 1, replicas: [1, 2, 3], isr: [1]);
        Partition(1, leader: 2, replicas: [2, 3, 1], isr: [2, 3, 1]);
        Partition(2, leader: 3, replicas: [3, 1, 2], isr: [3, 1, 2]);

        Assert.Equal([1], StalledAfter(Patience));
    }

    [Fact]
    public void OfTwoBrokersThatDoNotGetOnNeitherIsBlamed()
    {
        Partition(0, leader: 1, replicas: [1, 2], isr: [1]);
        Partition(1, leader: 2, replicas: [2, 1], isr: [2]);

        Assert.Empty(StalledAfter(Patience));
    }

    [Fact]
    public void AFollowerBehindOnOnePartitionIsNotStalled()
    {
        Partition(0, leader: 1, replicas: [1, 2, 3], isr: [1, 2]);
        Partition(1, leader: 2, replicas: [2, 3, 1], isr: [2, 3, 1]);

        Assert.Empty(StalledAfter(Patience));
    }

    [Fact]
    public void AQuietClusterHasNoStalledBroker()
    {
        // Nothing is written, nothing is fetched, and every replica has all there is: idle is not stalled.
        for (var partition = 0; partition < 3; partition++)
            Partition(partition, leader: partition + 1, replicas: [1, 2, 3], isr: [1, 2, 3]);

        Assert.Empty(StalledAfter(10 * Patience));
    }

    [Fact]
    public void ABrokerThatIsDownIsNotStalledButGone()
    {
        Partition(0, leader: 1, replicas: [1, 2, 3], isr: [1, 2]);
        _down.Add(3);

        Assert.Empty(StalledAfter(Patience));
    }

    [Fact]
    public void ItIsStalledAfterTheTimeGivenAndForAsLongAsItLasts()
    {
        Partition(0, leader: 1, replicas: [1, 2, 3], isr: [1, 2]);
        Assert.Empty(_progress.Look().Stalled);
        _time.Advance(Patience - TimeSpan.FromMilliseconds(1));
        Assert.Empty(_progress.Look().Stalled);

        // Caught up in between, as a broker that restarted does: the time starts anew.
        _state.UpdateIsr(Tp(0), [1, 2, 3]);
        Assert.Empty(_progress.Look().Stalled);
        _state.UpdateIsr(Tp(0), [1, 2]);
        Assert.Empty(StalledAfter(Patience - TimeSpan.FromMilliseconds(1)));

        _time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal([3], _progress.Look().Stalled);
        Assert.True(_progress.IsStalled(3));

        // Told once.
        Assert.Empty(_progress.Look().Stalled);

        _state.UpdateIsr(Tp(0), [1, 2, 3]);
        Assert.Equal([3], _progress.Look().Recovered);
        Assert.False(_progress.IsStalled(3));
    }

    private IReadOnlyList<int> StalledAfter(TimeSpan time)
    {
        Assert.Empty(_progress.Look().Stalled);
        _time.Advance(time);
        return _progress.Look().Stalled;
    }

    private static TopicPartition Tp(int partition) => new() { Topic = "orders", Partition = partition };

    private void Partition(int partition, int leader, List<int> replicas, List<int> isr)
    {
        _state.AssignReplicas(Tp(partition), replicas, 1);
        _state.UpdateIsr(Tp(partition), isr);
        _state.ElectLeader(Tp(partition), leader);
    }

    private sealed class ManualTime : TimeProvider
    {
        private long _now;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
        public override long GetTimestamp() => _now;
        public void Advance(TimeSpan by) => _now += by.Ticks;
    }
}
