using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Runtime;

namespace Kuestenlogik.Surgewave.Testing;

/// <summary>
/// Waits for a state of a broker on the broker's own word that something changed, where tests looked every 100 ms
/// (#243, #259).
/// </summary>
/// <remarks>
/// A wait takes the signals of the next change, looks, and awaits them: a change between the look and the await has
/// completed a signal already, so none is missed. The timeout bounds the wait and is not what it waits on — a wait
/// that ends by it has failed.
/// </remarks>
public static class TestSignals
{
    /// <summary>
    /// True once <paramref name="condition"/> holds, looked at now and after each of <paramref name="changes"/>;
    /// false where it does not hold by <paramref name="timeout"/>.
    /// </summary>
    /// <param name="condition">What is waited for.</param>
    /// <param name="changes">The signals of the next change, taken anew before each look.</param>
    /// <param name="timeout">The bound of the wait.</param>
    /// <param name="ct">Cancels the wait.</param>
    public static async Task<bool> WaitForAsync(
        Func<bool> condition, Func<IEnumerable<Task>> changes, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(condition);
        ArgumentNullException.ThrowIfNull(changes);

        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bounded.CancelAfter(timeout);
        var expired = Task.Delay(Timeout.Infinite, bounded.Token);

        while (true)
        {
            var next = changes().Append(expired).ToArray();
            if (condition())
                return true;

            if (expired.IsCompleted)
            {
                ct.ThrowIfCancellationRequested();
                return false;
            }

            await Task.WhenAny(next).ConfigureAwait(false);
        }
    }

    /// <summary>Waits for a state of the cluster as this <see cref="ClusterState"/> holds it: topics, partitions, members.</summary>
    public static Task<bool> WaitForAsync(
        this ClusterState state, Func<bool> condition, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(state);
        return WaitForAsync(condition, () => ChangesOf(state), timeout, ct);
    }

    /// <summary>
    /// Waits for a state of this broker: its view of the cluster, its topics, the classic groups it coordinates, whether
    /// it is the controller, and the health of its peers.
    /// </summary>
    public static Task<bool> WaitForAsync(
        this SurgewaveRuntime broker, Func<bool> condition, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return WaitForAsync(condition, () => ChangesOf(broker), timeout, ct);
    }

    /// <summary>Waits for a state that several brokers have to reach together, on a change of any of them.</summary>
    public static Task<bool> WaitForAsync(
        this IEnumerable<SurgewaveRuntime> brokers, Func<bool> condition, TimeSpan timeout, CancellationToken ct = default)
    {
        var all = brokers.ToArray();
        return WaitForAsync(condition, () => all.SelectMany(ChangesOf), timeout, ct);
    }

    /// <summary>Waits until this broker has a topic, with <paramref name="partitions"/> partitions where that is given.</summary>
    public static Task<bool> WaitForTopicAsync(
        this SurgewaveRuntime broker, string topic, TimeSpan timeout, int? partitions = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return broker.WaitForAsync(
            () => broker.LogManager.GetTopicMetadata(topic) is { } found && (partitions is null || found.PartitionCount == partitions),
            timeout, ct);
    }

    /// <summary>Waits until this broker has no topic of that name any more.</summary>
    public static Task<bool> WaitForTopicGoneAsync(
        this SurgewaveRuntime broker, string topic, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return broker.WaitForAsync(() => broker.LogManager.GetTopicMetadata(topic) is null, timeout, ct);
    }

    /// <summary>Waits until a classic group this broker coordinates has that many members; a group it does not know has none.</summary>
    public static Task<bool> WaitForGroupMembersAsync(
        this SurgewaveRuntime broker, string groupId, int members, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(broker);
        return broker.WaitForAsync(
            () => broker.ConsumerGroups.FirstOrDefault(g => g.GroupId == groupId).MemberCount == members, timeout, ct);
    }

    /// <summary>Waits until this controller is in office.</summary>
    public static Task<bool> WaitForOfficeAsync(
        this ClusterController controller, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(controller);
        return WaitForAsync(() => controller.IsController, () => [controller.OfficeChanged], timeout, ct);
    }

    /// <summary>Waits until this node leads.</summary>
    public static Task<bool> WaitForLeadershipAsync(
        this RaftNode node, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(node);
        return node.WaitForAsync(() => node.IsLeader, timeout, ct);
    }

    /// <summary>
    /// Waits for a state of this node that changes with its leadership: who leads, in which term, and whether it is
    /// this node.
    /// </summary>
    public static async Task<bool> WaitForAsync(
        this RaftNode node, Func<bool> condition, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(node);

        var changed = new ChangeSignal();
        void OnLeadershipChanged(RaftLeadership leadership) => changed.Notify();

        node.LeadershipChanged += OnLeadershipChanged;
        try
        {
            return await WaitForAsync(condition, () => [changed.Next], timeout, ct).ConfigureAwait(false);
        }
        finally
        {
            node.LeadershipChanged -= OnLeadershipChanged;
        }
    }

    private static IEnumerable<Task> ChangesOf(ClusterState state) =>
        [state.TopicsChanged, state.PartitionsChanged, state.MembershipChanged];

    private static IEnumerable<Task> ChangesOf(SurgewaveRuntime broker)
    {
        // A broker without a cluster has no cluster state and no controller: its topics and groups are what changes.
        IEnumerable<Task> own = 
        [
            broker.LogManager.TopicsChanged, broker.ConsumerGroupsChanged, broker.ControllerChanged, broker.PeerHealthChanged,
        ];
        return broker.ClusterState is { } state ? own.Concat(ChangesOf(state)) : own;
    }
}
