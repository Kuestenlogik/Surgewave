using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Client.Native.Operations.ConsumerGroups;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Client.Consumer;

/// <summary>
/// Distributes the partitions of the subscribed topics over the members of a group, by member id.
/// </summary>
internal delegate Dictionary<string, List<(string Topic, int Partition)>> GroupAssignor(
    IReadOnlyList<(string MemberId, IReadOnlyCollection<string> Topics)> subscriptions,
    IReadOnlyDictionary<string, int> partitionCounts);

/// <summary>
/// One consumer's membership in a group: joins it, distributes the partitions when it leads, and keeps the session
/// alive. It says when the group has to be joined again (<see cref="RejoinDue"/>) and leaves it to its owner when to:
/// the partitions held until then are the owner's to give up first (#116).
/// </summary>
internal sealed class ConsumerGroupMembership(
    Func<SurgewaveNativeClient> connection,
    string groupId,
    string clientId,
    int sessionTimeoutMs,
    int rebalanceTimeoutMs,
    int heartbeatIntervalMs,
    GroupAssignor? assignor = null) : IAsyncDisposable
{
    // How often the leader looks whether the topics have other partitions than it distributed. A topic that was not
    // there at all is looked for with every heartbeat.
    private static readonly TimeSpan PartitionCheckInterval = TimeSpan.FromSeconds(30);

    // A coordinator that is reading the group's partition has an answer soon.
    private static readonly TimeSpan CoordinatorRetryDelay = TimeSpan.FromMilliseconds(200);

    private readonly CancellationTokenSource _disposing = new();
    private Task? _heartbeats;
    private volatile Member? _member;
    private volatile bool _joining;
    private volatile bool _rejoinDue;

    // The group has dropped this member: the id it had is not to be asked for again.
    private volatile bool _dropped;

    // What this member distributed as the leader; null while another one leads.
    private volatile Distribution? _distributed;

    private sealed record Distribution(IReadOnlyCollection<string> Topics, Dictionary<string, int> PartitionCounts);

    private sealed record Member(string Id, int Generation);

    /// <summary>The id the group gave this member; null before the first join.</summary>
    public string? MemberId => _member?.Id;

    public int Generation => _member?.Generation ?? -1;

    /// <summary>
    /// Whether the group went on without this member, after its session ran out say. Its partitions may be another
    /// member's by now, and a commit would turn that one's progress back.
    /// </summary>
    public bool Dropped => _dropped;

    /// <summary>Whether the group rebalances, or has dropped this member, and has to be joined again.</summary>
    public bool RejoinDue => _rejoinDue;

    /// <summary>Raised when a heartbeat did not get through, from the task that sends them.</summary>
    public event Action? HeartbeatFailed;

    /// <summary>
    /// Joins the group, waits for its other members, and returns the partitions this member is to consume.
    /// </summary>
    public async Task<List<(string Topic, int Partition)>> JoinAsync(
        SurgewaveNativeClient client, IReadOnlyCollection<string> topics, CancellationToken cancellationToken)
    {
        var subscription = ConsumerProtocolCodec.BuildConsumerMetadata([.. topics]);
        List<(string Name, byte[] Metadata)> protocols = [("range", subscription), ("roundrobin", subscription)];

        _joining = true;
        try
        {
            while (true)
            {
                try
                {
                    var joined = Checked(SurgewaveOpCode.JoinGroup, await client.Groups.JoinAsync(
                        groupId, _dropped ? null : _member?.Id, clientId, "consumer",
                        sessionTimeoutMs, rebalanceTimeoutMs, protocols, cancellationToken).ConfigureAwait(false), r => r.ErrorCode);
                    var member = new Member(joined.MemberId, joined.GenerationId);
                    _member = member;
                    _dropped = false;

                    _distributed = null;
                    var assignments = joined.LeaderId == member.Id
                        ? await DistributeAsync(client, joined.Members, topics, cancellationToken).ConfigureAwait(false)
                        : [];

                    var synced = Checked(SurgewaveOpCode.SyncGroup, await client.Groups.SyncAsync(
                        groupId, member.Id, member.Generation, assignments, cancellationToken).ConfigureAwait(false), r => r.ErrorCode);

                    _rejoinDue = false;
                    _heartbeats ??= SendHeartbeatsAsync();
                    return ConsumerProtocolCodec.ParseAssignment(synced.Assignment);
                }
                catch (SurgewaveProtocolException ex) when (DropsMember(ex.ErrorCode))
                {
                    if (_dropped || _member is null)
                        throw; // it named no id
                    _dropped = true;
                }
                catch (SurgewaveProtocolException ex) when (StartsNewRound(ex.ErrorCode))
                {
                    // Somebody else joined or left between the join and the sync.
                }
                catch (SurgewaveProtocolException ex) when (ex.ErrorCode == SurgewaveErrorCode.CoordinatorNotAvailable)
                {
                    await Task.Delay(CoordinatorRetryDelay, cancellationToken).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            _joining = false;
        }
    }

    // An error comes in the frame's header or, from older brokers, in the payload.
    private static T Checked<T>(SurgewaveOpCode opCode, T response, Func<T, int> errorCode)
        => errorCode(response) is var code and not 0
            ? throw new SurgewaveProtocolException((SurgewaveErrorCode)code, opCode)
            : response;

    private static bool DropsMember(SurgewaveErrorCode code)
        => code is SurgewaveErrorCode.UnknownMemberId or SurgewaveErrorCode.GroupNotFound;

    private static bool StartsNewRound(SurgewaveErrorCode code)
        => code is SurgewaveErrorCode.RebalanceInProgress or SurgewaveErrorCode.IllegalGeneration;

    // The leader's part: the partitions of every topic somebody subscribes to, over the members that subscribe to it.
    private async Task<List<(string MemberId, byte[] Assignment)>> DistributeAsync(
        SurgewaveNativeClient client, List<JoinGroupMember> members, IReadOnlyCollection<string> ownTopics, CancellationToken cancellationToken)
    {
        var subscriptions = members
            .Select(m => (m.MemberId, Topics: ConsumerProtocolCodec.ParseSubscription(m.Metadata) ?? ownTopics))
            .ToList();
        var subscribed = subscriptions.SelectMany(s => s.Topics).ToHashSet();
        var counts = await PartitionCountsAsync(client, subscribed, cancellationToken).ConfigureAwait(false);
        _distributed = new Distribution(subscribed, counts);

        return [.. (assignor ?? RoundRobin)(subscriptions, counts)
            .Select(a => (a.Key, ConsumerProtocolCodec.BuildAssignment(a.Value)))];
    }

    private static async Task<Dictionary<string, int>> PartitionCountsAsync(
        SurgewaveNativeClient client, IReadOnlyCollection<string> topics, CancellationToken cancellationToken)
        => (await client.Topics.ListAsync(cancellationToken).ConfigureAwait(false))
            .Where(t => topics.Contains(t.Name))
            .ToDictionary(t => t.Name, t => t.PartitionCount);

    internal static Dictionary<string, List<(string Topic, int Partition)>> RoundRobin(
        IReadOnlyList<(string MemberId, IReadOnlyCollection<string> Topics)> subscriptions, IReadOnlyDictionary<string, int> partitionCounts)
    {
        var assigned = subscriptions.ToDictionary(s => s.MemberId, _ => new List<(string, int)>());
        var next = 0;
        foreach (var topic in subscriptions.SelectMany(s => s.Topics).Distinct())
        {
            var partitions = partitionCounts.GetValueOrDefault(topic);
            for (var partition = 0; partition < partitions; partition++)
            {
                while (!subscriptions[next % subscriptions.Count].Topics.Contains(topic))
                    next++;
                assigned[subscriptions[next++ % subscriptions.Count].MemberId].Add((topic, partition));
            }
        }
        return assigned;
    }

    private async Task SendHeartbeatsAsync()
    {
        var interval = TimeSpan.FromMilliseconds(heartbeatIntervalMs);
        var checkedAt = Environment.TickCount64;
        while (true)
        {
            try
            {
                await Task.Delay(interval, _disposing.Token).ConfigureAwait(false);

                // A member that is joining is heard from by that, and has no generation to name.
                if (_joining || _member is not { } member)
                    continue;

                SurgewaveErrorCode code;
                try
                {
                    code = (SurgewaveErrorCode)await connection().Groups.HeartbeatAsync(
                        groupId, member.Id, member.Generation, _disposing.Token).ConfigureAwait(false);
                }
                catch (SurgewaveProtocolException ex)
                {
                    code = ex.ErrorCode;
                }

                // An answer about a generation that has been left since is no reason to join again.
                if (_joining || member != _member)
                    continue;

                if (DropsMember(code))
                    _dropped = true;
                if (DropsMember(code) || StartsNewRound(code))
                    _rejoinDue = true;
                else if (code != SurgewaveErrorCode.None)
                    HeartbeatFailed?.Invoke();
                else if (_distributed is { } distributed
                    && (distributed.PartitionCounts.Count < distributed.Topics.Count
                        || Environment.TickCount64 - checkedAt >= PartitionCheckInterval.TotalMilliseconds))
                {
                    checkedAt = Environment.TickCount64;
                    var counts = await PartitionCountsAsync(connection(), distributed.Topics, _disposing.Token).ConfigureAwait(false);
                    if (distributed == _distributed
                        && !(counts.Count == distributed.PartitionCounts.Count && counts.All(distributed.PartitionCounts.Contains)))
                    {
                        _rejoinDue = true;
                    }
                }
            }
            catch (OperationCanceledException) when (_disposing.IsCancellationRequested)
            {
                return;
            }
            catch (Exception)
            {
                // The session may run out at the broker; the next heartbeat that arrives finds out.
                HeartbeatFailed?.Invoke();
            }
        }
    }

    /// <summary>Leaves the group, so that the others need not wait for the session to run out.</summary>
    public async Task LeaveAsync(SurgewaveNativeClient client, CancellationToken cancellationToken)
    {
        if (_member is not { } member || _dropped)
            return;
        _dropped = true;
        await client.Groups.LeaveAsync(groupId, member.Id, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Ends the heartbeats, without leaving the group.</summary>
    public async ValueTask DisposeAsync()
    {
        if (_disposing.IsCancellationRequested)
            return;
        await _disposing.CancelAsync().ConfigureAwait(false);
        if (_heartbeats is { } heartbeats)
            await heartbeats.ConfigureAwait(false);
        _disposing.Dispose();
    }
}
