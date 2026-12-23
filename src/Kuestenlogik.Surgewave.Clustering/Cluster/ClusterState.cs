using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// Maintains the cluster-wide state including brokers, topics, and partition assignments.
/// Thread-safe for concurrent access.
/// </summary>
public sealed class ClusterState
{
    private readonly ConcurrentDictionary<int, BrokerNode> _brokers = new();
    private readonly ConcurrentDictionary<string, TopicMetadata> _topics = new();
    private readonly ConcurrentDictionary<TopicPartition, PartitionState> _partitionStates = new();
    private readonly ConcurrentDictionary<string, System.Collections.Immutable.ImmutableDictionary<string, string>> _groupConfigs =
        new(StringComparer.Ordinal);
    private readonly object _stateLock = new();
    private readonly Kuestenlogik.Surgewave.Core.Util.ChangeSignal _topicsChanged = new();

    /// <summary>
    /// Completes at the next change of the topics or their replicas (#214). Take it before looking, then await it.
    /// </summary>
    public Task TopicsChanged => _topicsChanged.Next;

    private readonly Kuestenlogik.Surgewave.Core.Util.ChangeSignal _partitionsChanged = new();

    /// <summary>
    /// Completes at the next change of a partition's leader or ISR (#162). Take it before looking, then await it.
    /// </summary>
    public Task PartitionsChanged => _partitionsChanged.Next;

    // #60 Inc6a — serializes all writes to _brokers so a read-modify-write (registration merge,
    // level convergence) cannot lose a concurrent update. A dedicated lock (not _stateLock) so broker
    // membership churn never contends with the per-partition state path. Reads stay lock-free on the
    // ConcurrentDictionary. Control-plane only — never taken on the produce/fetch hot path.
    private readonly object _brokerLock = new();

    private int _controllerId = -1;
    private readonly Kuestenlogik.Surgewave.Core.Util.ChangeSignal _membershipChanged = new();

    /// <summary>
    /// Current controller broker ID.
    /// </summary>
    public int ControllerId
    {
        get => Volatile.Read(ref _controllerId);
        set
        {
            if (Interlocked.Exchange(ref _controllerId, value) != value)
                _membershipChanged.Notify();
        }
    }

    /// <summary>
    /// Completes at the next change of the controller or of the registered brokers. Take it before looking, then
    /// await it.
    /// </summary>
    public Task MembershipChanged => _membershipChanged.Next;

    /// <summary>
    /// Controller epoch (increments on controller election).
    /// </summary>
    public int ControllerEpoch { get; set; }

    /// <summary>
    /// #72 Inc4 — invoked OUTSIDE the state lock after every STRICT controller-epoch advance
    /// (elections via <see cref="BecomeController"/> and fence-passing pushes). The hosts wire the
    /// node-local <c>ControllerEpochStore</c> here so a restart primes above every observed reign.
    /// </summary>
    public Action<int>? OnControllerEpochAdvanced { get; set; }

    /// <summary>
    /// #72 Inc4 — raise the controller epoch to a persisted floor at boot, WITHOUT claiming
    /// controllership and without touching the controller id. A restarted broker primes from
    /// its high-water file before any election, so <see cref="BecomeController"/> takes an epoch
    /// strictly above every reign this node ever observed.
    /// </summary>
    public void PrimeControllerEpochFloor(int epoch)
    {
        lock (_stateLock)
        {
            if (epoch > ControllerEpoch)
                ControllerEpoch = epoch;
        }
    }

    /// <summary>
    /// Election-time controller assumption: atomically increment the epoch and take the controller
    /// id, returning the new epoch. Takes <c>_stateLock</c> so a concurrent reader cannot observe the
    /// non-atomic read-increment-write half-done (a demoted ControllerId paired with the fresh epoch).
    /// </summary>
    public int BecomeController(int controllerId)
    {
        int newEpoch;
        lock (_stateLock)
        {
            ControllerEpoch++;
            ControllerId = controllerId;
            newEpoch = ControllerEpoch;
        }

        OnControllerEpochAdvanced?.Invoke(newEpoch); // #72 Inc4 — high-water persist, outside the lock
        return newEpoch;
    }

    private string? _clusterId;
    private readonly TaskCompletionSource<string> _clusterIdCommitted = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// The cluster id committed to the metadata log (#203), or <c>null</c> while this broker has not applied it.
    /// </summary>
    public string? ClusterId => Volatile.Read(ref _clusterId);

    /// <summary>Completes with the committed cluster id once this broker has applied it.</summary>
    public Task<string> ClusterIdCommitted => _clusterIdCommitted.Task;

    /// <summary>
    /// Takes <paramref name="clusterId"/> as the cluster's id unless it already has one: the first id in the log is
    /// the cluster's, on every broker alike.
    /// </summary>
    /// <returns>Whether the cluster's id is now <paramref name="clusterId"/>.</returns>
    public bool TrySetClusterId(string clusterId)
    {
        var existing = Interlocked.CompareExchange(ref _clusterId, clusterId, null);
        if (existing is null)
        {
            _clusterIdCommitted.TrySetResult(clusterId);
            return true;
        }

        return string.Equals(existing, clusterId, StringComparison.Ordinal);
    }

    /// <summary>
    /// This broker's ID.
    /// </summary>
    public int LocalBrokerId { get; set; }

    /// <summary>
    /// Metadata version (increments on each metadata change).
    /// Used for tracking metadata consistency across brokers.
    /// </summary>
    public long MetadataVersion
    {
        get => Interlocked.Read(ref _metadataVersion);
        set => Interlocked.Exchange(ref _metadataVersion, value);
    }

    private long _metadataVersion;

    /// <summary>
    /// Atomically increment and return the new metadata version.
    /// </summary>
    public long IncrementMetadataVersion() => Interlocked.Increment(ref _metadataVersion);

    /// <summary>
    /// All known brokers in the cluster.
    /// </summary>
    public IReadOnlyDictionary<int, BrokerNode> Brokers => _brokers;

    /// <summary>
    /// #60 Inc3 — the cluster-wide finalized inter-broker protocol level: the MIN of every registered
    /// broker's advertised <see cref="BrokerNode.InterBrokerProtocol"/> (a broker that never advertised
    /// the feature reads as <see cref="InterBrokerProtocolFeature.KafkaWire"/>). Returns
    /// <see cref="InterBrokerProtocolFeature.KafkaWire"/> for an empty cluster.
    /// <para>
    /// This is the safety anchor: the cluster only rises to a higher level once EVERY live or fenced
    /// broker supports it, so a single older peer pins the whole cluster to the Kafka wire. The
    /// transport gates (GatedControllerReplicaRpc, GatedTransactionMarkerReplicator) re-read it per send.
    /// </para>
    /// </summary>
    public short FinalizedInterBrokerProtocol
    {
        get
        {
            var finalized = short.MaxValue;
            var any = false;

            // Iterate the concurrent map directly via its lock-free enumerator — NOT _brokers.Values,
            // whose getter locks every bucket and copies all values into a fresh List on each access.
            // This is an observability getter, so a moving view of the map is fine; no LINQ, no O(N) copy.
            foreach (var kvp in _brokers)
            {
                any = true;
                var level = kvp.Value.InterBrokerProtocol;
                if (level < finalized)
                    finalized = level;
            }

            if (!any)
                return InterBrokerProtocolFeature.KafkaWire;

            return finalized;
        }
    }

    /// <summary>
    /// All topics.
    /// </summary>
    public IReadOnlyDictionary<string, TopicMetadata> Topics => _topics;

    /// <summary>
    /// All partition states.
    /// </summary>
    public IReadOnlyDictionary<TopicPartition, PartitionState> PartitionStates => _partitionStates;

    /// <summary>The groups' dynamic configs from the metadata log (#228), by group.</summary>
    public IEnumerable<KeyValuePair<string, IReadOnlyDictionary<string, string>>> GroupConfigs =>
        _groupConfigs.Select(g => KeyValuePair.Create(g.Key, (IReadOnlyDictionary<string, string>)g.Value));

    /// <summary>The configs set for the group, empty where none are.</summary>
    public IReadOnlyDictionary<string, string> GroupConfigsOf(string groupId) =>
        _groupConfigs.TryGetValue(groupId, out var configs) ? configs : System.Collections.Immutable.ImmutableDictionary<string, string>.Empty;

    /// <summary>Sets one config of a group, or removes it with a null value; a group without configs is dropped.</summary>
    public void SetGroupConfig(string groupId, string name, string? value)
    {
        lock (_stateLock)
        {
            var configs = GroupConfigsOf(groupId) as System.Collections.Immutable.ImmutableDictionary<string, string>
                ?? System.Collections.Immutable.ImmutableDictionary<string, string>.Empty;
            configs = value is null ? configs.Remove(name) : configs.SetItem(name, value);
            if (configs.IsEmpty)
                _groupConfigs.TryRemove(groupId, out _);
            else
                _groupConfigs[groupId] = configs;
        }
    }

    /// <summary>Adds the broker, or replaces what is known about it.</summary>
    public void AddBroker(BrokerNode broker)
    {
        lock (_brokerLock)
            _brokers[broker.BrokerId] = broker;
        _membershipChanged.Notify();
    }

    /// <summary>
    /// Atomically add-or-update a broker: adds <paramref name="ifAbsent"/> when the broker is unknown,
    /// otherwise applies <paramref name="mutate"/> to the current node — the read-modify-write runs
    /// under <c>_brokerLock</c>, which every broker mutator holds, so a concurrent registration or
    /// convergence cannot lose an update. Use instead of <see cref="GetBroker"/> + <see cref="AddBroker"/>
    /// for registration merges and level convergence (#60 Inc6a). Returns the stored node.
    /// <para>
    /// A CAS on the ConcurrentDictionary would be wrong here: <see cref="BrokerNode"/>'s equality is
    /// BrokerId-only (so it can be a dictionary key), which makes <c>TryUpdate</c>'s value comparison
    /// always match and defeats the compare-and-swap — hence the explicit lock.
    /// </para>
    /// </summary>
    public BrokerNode UpdateBroker(int brokerId, BrokerNode ifAbsent, Func<BrokerNode, BrokerNode> mutate)
        => UpdateBroker(brokerId, ifAbsent, mutate, out _);

    /// <summary>
    /// As <see cref="UpdateBroker(int,BrokerNode,Func{BrokerNode,BrokerNode})"/>, additionally
    /// reporting via <paramref name="inserted"/> whether the broker was newly added (true) or an
    /// existing node was mutated (false) — evaluated INSIDE the lock so callers can log accurately
    /// without a separate racy pre-read.
    /// </summary>
    public BrokerNode UpdateBroker(int brokerId, BrokerNode ifAbsent, Func<BrokerNode, BrokerNode> mutate, out bool inserted)
    {
        lock (_brokerLock)
        {
            var present = _brokers.TryGetValue(brokerId, out var current);
            inserted = !present;
            var next = present ? mutate(current!) : ifAbsent;
            _brokers[brokerId] = next;
            if (!present)
                _membershipChanged.Notify();
            return next;
        }
    }

    /// <summary>
    /// Register or update a broker with the given ID, host, and port.
    /// </summary>
    public void RegisterBroker(int brokerId, string host, int port, string? rack = null)
    {
        lock (_brokerLock)
            _brokers[brokerId] = new BrokerNode
            {
                BrokerId = brokerId,
                Host = host,
                Port = port,
                Rack = rack
            };
        _membershipChanged.Notify();
    }

    /// <summary>Forgets the broker.</summary>
    public void RemoveBroker(int brokerId)
    {
        lock (_brokerLock)
            _brokers.TryRemove(brokerId, out _);
    }

    /// <summary>The broker of the given id, or <c>null</c> if it is not known.</summary>
    public BrokerNode? GetBroker(int brokerId)
    {
        return _brokers.TryGetValue(brokerId, out var broker) ? broker : null;
    }

    /// <summary>Adds the topic, or replaces what is known about it.</summary>
    public void AddTopic(TopicMetadata topic)
    {
        _topics[topic.Name] = topic;
        _topicsChanged.Notify();
    }

    /// <summary>
    /// Sets and removes configs of a topic, as the metadata log's ConfigChanged says (#119). False when the topic is
    /// unknown.
    /// </summary>
    public bool ChangeTopicConfig(string topicName, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed)
    {
        lock (_stateLock)
        {
            if (!_topics.TryGetValue(topicName, out var topic))
                return false;
            var config = new Dictionary<string, string>(topic.Config);
            foreach (var (key, value) in set)
                config[key] = value;
            foreach (var key in removed)
                config.Remove(key);
            _topics[topicName] = topic with { Config = config };
        }
        _topicsChanged.Notify();
        return true;
    }

    /// <summary>Forgets the topic and the state of its partitions.</summary>
    public void RemoveTopic(string topicName)
    {
        _topics.TryRemove(topicName, out _);

        // Remove partition states
        var partitionsToRemove = _partitionStates.Keys
            .Where(tp => tp.Topic == topicName)
            .ToList();

        foreach (var tp in partitionsToRemove)
        {
            _partitionStates.TryRemove(tp, out _);
        }
        _topicsChanged.Notify();
    }

    /// <summary>The topic of the given name, or <c>null</c> if it is not known.</summary>
    public TopicMetadata? GetTopic(string topicName)
    {
        return _topics.TryGetValue(topicName, out var topic) ? topic : null;
    }

    /// <summary>
    /// Gives a topic more partitions, as the metadata log's PartitionsAdded says (#321). A count that is not above
    /// the topic's own changes nothing, and neither does a topic that is unknown.
    /// </summary>
    public void ExtendTopic(string topicName, int partitionCount)
    {
        lock (_stateLock)
        {
            if (!_topics.TryGetValue(topicName, out var topic) || partitionCount <= topic.PartitionCount)
                return;
            _topics[topicName] = topic with { PartitionCount = partitionCount };
        }
        _topicsChanged.Notify();
    }

    /// <summary>
    /// Resolve a topic by its unique ID. Used by the controller to map the
    /// TopicId carried in flexible inter-broker requests (e.g. AlterPartition
    /// v2+) back to a topic name. Returns <c>null</c> if unknown.
    /// </summary>
    public TopicMetadata? GetTopicById(Guid topicId)
    {
        if (topicId == Guid.Empty)
            return null;

        foreach (var topic in _topics.Values)
        {
            if (topic.TopicId == topicId)
                return topic;
        }

        return null;
    }

    /// <summary>The state of the partition, or <c>null</c> if it is not known.</summary>
    public PartitionState? GetPartitionState(TopicPartition tp)
    {
        return _partitionStates.TryGetValue(tp, out var state) ? state : null;
    }

    /// <summary>The state of the partition, created empty if it is not known.</summary>
    public PartitionState GetOrCreatePartitionState(TopicPartition tp)
    {
        return _partitionStates.GetOrAdd(tp, _ => new PartitionState { TopicPartition = tp });
    }

    /// <summary>Changes the state of the partition under its lock.</summary>
    public void UpdatePartitionState(TopicPartition tp, Action<PartitionState> update)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            update(state);
        }
        _partitionsChanged.Notify();
    }

    /// <summary>
    /// Remove partition state for a specific partition.
    /// </summary>
    public bool RemovePartitionState(TopicPartition tp)
    {
        return _partitionStates.TryRemove(tp, out _);
    }

    /// <summary>
    /// Get all partition states as key-value pairs.
    /// </summary>
    public IEnumerable<(TopicPartition, PartitionState)> GetAllPartitionStates()
    {
        return _partitionStates.Select(kvp => (kvp.Key, kvp.Value));
    }

    /// <summary>
    /// Get all partitions where this broker is the leader.
    /// </summary>
    public IEnumerable<TopicPartition> GetLeaderPartitions(int brokerId)
    {
        return _partitionStates
            .Where(kvp => kvp.Value.LeaderBrokerId == brokerId)
            .Select(kvp => kvp.Key);
    }

    /// <summary>
    /// Get all partitions where this broker is a follower.
    /// </summary>
    public IEnumerable<TopicPartition> GetFollowerPartitions(int brokerId)
    {
        return _partitionStates
            .Where(kvp => kvp.Value.Replicas.Contains(brokerId) && kvp.Value.LeaderBrokerId != brokerId)
            .Select(kvp => kvp.Key);
    }

    /// <summary>
    /// Get all partitions assigned to this broker (leader or follower).
    /// </summary>
    public IEnumerable<TopicPartition> GetAssignedPartitions(int brokerId)
    {
        return _partitionStates
            .Where(kvp => kvp.Value.Replicas.Contains(brokerId))
            .Select(kvp => kvp.Key);
    }

    /// <summary>
    /// Check if this broker is the leader for the given partition.
    /// </summary>
    public bool IsLeader(TopicPartition tp, int brokerId)
    {
        return _partitionStates.TryGetValue(tp, out var state) && state.LeaderBrokerId == brokerId;
    }

    /// <summary>
    /// Assign replicas to a partition.
    /// </summary>
    /// <summary>
    /// A partition's replicas as one consistent copy, read under the lock its assignment is written under; empty while
    /// the partition has none assigned yet.
    /// </summary>
    public IReadOnlyList<int> ReplicasOf(TopicPartition tp)
    {
        lock (_stateLock)
            return _partitionStates.TryGetValue(tp, out var state) ? [.. state.Replicas] : [];
    }

    /// <summary>
    /// Sets a partition's replicas. A partition that has no leader yet gets its first replica as its leader, or
    /// <paramref name="leader"/> where one of them is named (#334), and starts with <paramref name="initialIsr"/>
    /// in sync where one is given (#306).
    /// </summary>
    /// <param name="tp">The partition.</param>
    /// <param name="replicas">The brokers that hold a replica, the preferred leader first.</param>
    /// <param name="minIsr">How many replicas have to be in sync for a write with <c>acks=all</c>.</param>
    /// <param name="initialIsr">
    /// The replicas a new partition starts with in sync: their logs are as empty as the leader's. Without it the
    /// partition starts with its leader alone, and the others join as they catch up. Ignored for a partition that
    /// has a leader: its ISR is what that leader has reported.
    /// </param>
    /// <param name="leader">The broker that leads the partition, or <c>null</c> to take the first replica.</param>
    public void AssignReplicas(
        TopicPartition tp, List<int> replicas, int minIsr = 1, IReadOnlyList<int>? initialIsr = null, int? leader = null)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            state.Replicas.Clear();
            state.Replicas.AddRange(replicas);
            state.MinInSyncReplicas = minIsr;

            // If no leader, elect from replicas
            if (state.LeaderBrokerId == -1 && replicas.Count > 0)
            {
                ElectLeader(tp, leader is { } named && replicas.Contains(named) ? named : replicas[0]);

                // The election put the leader in; the others follow in the order of the replicas.
                foreach (var replica in initialIsr ?? [])
                {
                    if (replicas.Contains(replica) && !state.Isr.Contains(replica))
                        state.Isr.Add(replica);
                }
            }
        }
        _topicsChanged.Notify();
    }

    /// <summary>
    /// Changes the replicas of a partition that has some (#249). Its leader and leader epoch stay; a replica that is
    /// taken out is out of the ISR too.
    /// </summary>
    /// <param name="tp">The partition.</param>
    /// <param name="replicas">The brokers that hold a replica, the preferred leader first.</param>
    /// <param name="adding">Those of <paramref name="replicas"/> the reassignment brings in; empty once it is done.</param>
    /// <param name="removing">Those of <paramref name="replicas"/> it takes out in the end; empty once it is done.</param>
    /// <returns>
    /// The replicas from before; null where nothing was changed: the partition is not known, or its leader is not
    /// among the new replicas and has to be moved first.
    /// </returns>
    public IReadOnlyList<int>? ReassignReplicas(
        TopicPartition tp, IReadOnlyList<int> replicas, IReadOnlyList<int> adding, IReadOnlyList<int> removing)
    {
        List<int> before;
        lock (_stateLock)
        {
            if (!_partitionStates.TryGetValue(tp, out var state))
                return null;
            if (state.LeaderBrokerId >= 0 && !replicas.Contains(state.LeaderBrokerId))
                return null;

            before = [.. state.Replicas];
            Replace(state.Replicas, replicas);
            Replace(state.AddingReplicas, adding);
            Replace(state.RemovingReplicas, removing);
            state.Isr.RemoveAll(broker => !replicas.Contains(broker));
            state.OfflineReplicas.RemoveAll(broker => !replicas.Contains(broker));
        }
        _topicsChanged.Notify();
        _partitionsChanged.Notify();
        return before;
    }

    /// <summary>The partitions whose replicas are being moved, each as one consistent copy (#249).</summary>
    public IReadOnlyList<PartitionInReassignment> PartitionsInReassignment()
    {
        lock (_stateLock)
        {
            return [.. _partitionStates.Where(p => p.Value.IsReassigning).Select(p => new PartitionInReassignment(
                p.Key, [.. p.Value.Replicas], [.. p.Value.AddingReplicas], [.. p.Value.RemovingReplicas],
                [.. p.Value.Isr], p.Value.LeaderBrokerId))];
        }
    }

    /// <summary>
    /// Elect a new leader for the partition.
    /// </summary>
    public bool ElectLeader(TopicPartition tp, int preferredLeader = -1)
    {
        try
        {
            return ElectLeaderCore(tp, preferredLeader);
        }
        finally
        {
            _partitionsChanged.Notify();
        }
    }

    private bool ElectLeaderCore(TopicPartition tp, int preferredLeader)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);

            // Try preferred leader first
            if (preferredLeader >= 0 && state.Replicas.Contains(preferredLeader))
            {
                state.LeaderBrokerId = preferredLeader;
                state.LeaderEpoch++;

                // Add to ISR if not already
                if (!state.Isr.Contains(preferredLeader))
                {
                    state.Isr.Add(preferredLeader);
                }

                return true;
            }

            // Otherwise elect from ISR
            if (state.Isr.Count > 0)
            {
                state.LeaderBrokerId = state.Isr[0];
                state.LeaderEpoch++;
                return true;
            }

            // Unclean leader election: elect from any replica
            if (state.Replicas.Count > 0)
            {
                state.LeaderBrokerId = state.Replicas[0];
                state.LeaderEpoch++;
                state.Isr.Clear();
                state.Isr.Add(state.LeaderBrokerId);
                return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Gives the partition the leader the metadata log names, in a new leader epoch, and with it the in-sync replicas
    /// the entry names, where it names any (#298).
    /// </summary>
    /// <returns>False, with nothing changed, where that broker is no replica of the partition.</returns>
    public bool SetLeader(TopicPartition tp, int leader, IReadOnlyList<int>? isr = null)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            if (state.Replicas.Count > 0 && !state.Replicas.Contains(leader))
                return false;

            state.LeaderBrokerId = leader;
            state.LeaderEpoch++;
            if (isr is not null)
            {
                state.Isr.Clear();
                state.Isr.AddRange(isr);
            }
            if (!state.Isr.Contains(leader))
                state.Isr.Add(leader);
        }
        _partitionsChanged.Notify();
        return true;
    }

    /// <summary>
    /// Leaves the partition without a leader, in a new leader epoch, and its ISR as it is (#253): what the metadata
    /// log says when the last in-sync replica has failed and no other replica may take its place.
    /// </summary>
    public void ClearLeader(TopicPartition tp)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            state.LeaderBrokerId = -1;
            state.LeaderEpoch++;
        }
        _partitionsChanged.Notify();
    }

    /// <summary>
    /// Update ISR for a partition.
    /// </summary>
    public void UpdateIsr(TopicPartition tp, List<int> isr)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            state.Isr.Clear();
            state.Isr.AddRange(isr);
        }
        _partitionsChanged.Notify();
    }

    /// <summary>
    /// Return a point-in-time copy of a partition's ISR, taken under the state
    /// lock so callers never observe a torn list mid-mutation. Returns an empty
    /// list for an unknown partition.
    /// </summary>
    public List<int> GetIsrSnapshot(TopicPartition tp)
    {
        lock (_stateLock)
        {
            return _partitionStates.TryGetValue(tp, out var state)
                ? [.. state.Isr]
                : [];
        }
    }

    /// <summary>
    /// Add a replica to the ISR.
    /// </summary>
    /// <returns>True if the broker was actually added (wasn't already in ISR).</returns>
    public bool AddToIsr(TopicPartition tp, int brokerId)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            // A broker that is no replica of the partition any more may still have a fetch on its way (#249).
            if (state.Isr.Contains(brokerId) || (state.Replicas.Count > 0 && !state.Replicas.Contains(brokerId)))
                return false;
            state.Isr.Add(brokerId);
        }
        _partitionsChanged.Notify();
        return true;
    }

    /// <summary>
    /// Remove a replica from the ISR.
    /// </summary>
    /// <returns>True if the broker was actually removed (was in ISR).</returns>
    public bool RemoveFromIsr(TopicPartition tp, int brokerId)
    {
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            if (!state.Isr.Remove(brokerId))
                return false;
        }
        _partitionsChanged.Notify();
        return true;
    }

    /// <summary>
    /// Gives the partition the state a snapshot of the metadata log says it has (#354): its leader and epoch, its replicas
    /// and those in sync. What this broker knows of the partition's log stays.
    /// </summary>
    /// <returns>Its replicas, leader and leader epoch from before; none, -1 and 0 for a partition that was not known.</returns>
    public (IReadOnlyList<int> Replicas, int Leader, int LeaderEpoch) TakePartition(
        TopicPartition tp, int leader, int leaderEpoch, IReadOnlyList<int> replicas, IReadOnlyList<int> isr, int minIsr,
        IReadOnlyList<int> adding, IReadOnlyList<int> removing)
    {
        (IReadOnlyList<int>, int, int) before;
        lock (_stateLock)
        {
            var state = GetOrCreatePartitionState(tp);
            before = ([.. state.Replicas], state.LeaderBrokerId, state.LeaderEpoch);
            state.LeaderBrokerId = leader;
            state.LeaderEpoch = leaderEpoch;
            state.MinInSyncReplicas = minIsr;
            Replace(state.Replicas, replicas);
            Replace(state.Isr, isr);
            Replace(state.AddingReplicas, adding);
            Replace(state.RemovingReplicas, removing);
            state.OfflineReplicas.RemoveAll(broker => !replicas.Contains(broker));
        }
        _topicsChanged.Notify();
        _partitionsChanged.Notify();
        return before;
    }

    /// <summary>
    /// Set partition state directly.
    /// </summary>
    public void SetPartitionState(TopicPartition tp, PartitionState state)
    {
        _partitionStates[tp] = state;
    }

    private static void Replace(List<int> list, IReadOnlyList<int> with)
    {
        list.Clear();
        list.AddRange(with);
    }
}

/// <summary>A partition whose replicas are being moved, as it was when it was looked at (#249).</summary>
/// <param name="Partition">The partition.</param>
/// <param name="Replicas">All its replicas: those of the target first, then those to be taken out.</param>
/// <param name="Adding">The replicas brought in.</param>
/// <param name="Removing">The replicas to be taken out.</param>
/// <param name="Isr">The replicas in sync.</param>
/// <param name="Leader">The leader's broker id; -1 without one.</param>
public sealed record PartitionInReassignment(
    TopicPartition Partition, IReadOnlyList<int> Replicas, IReadOnlyList<int> Adding, IReadOnlyList<int> Removing,
    IReadOnlyList<int> Isr, int Leader)
{
    /// <summary>The replicas the partition has once the reassignment is done.</summary>
    public IReadOnlyList<int> Target { get; } = [.. Replicas.Except(Removing)];

    /// <summary>
    /// Whether the reassignment can be brought to its end: every replica it brings in is in sync, and one that stays is.
    /// </summary>
    public bool CanBeCompleted => Adding.All(Isr.Contains) && Target.Any(Isr.Contains);
}
