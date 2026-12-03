using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Broker;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;

/// <summary>
/// Handler for Raft consensus APIs: Vote, BeginQuorumEpoch, EndQuorumEpoch, DescribeQuorum, FetchSnapshot.
/// These APIs implement the Raft protocol for ZooKeeper-free cluster management.
/// </summary>
public sealed partial class RaftApiHandler : IKafkaRequestHandler
{
    private readonly IBrokerConfigView _config;
    private RaftNode? _raftNode;
    private RaftPersistence? _raftPersistence;
    private ClusterState _clusterState;
    private readonly ILogger<RaftApiHandler> _logger;

    // The Raft metadata topic - always partition 0
    private const string MetadataTopicName = "__cluster_metadata";
    private const int MetadataPartition = 0;

    // The listener the metadata log is replicated over: the replication port.
    private const string QuorumListenerName = "REPLICATION";

    private IQuorumDescriber? _quorum;

    /// <summary>
    /// Sets who describes the quorum as the leader of the metadata log knows it (#340): the cluster controller,
    /// which asks the leader where this broker is none. Without it the handler answers only where this node leads.
    /// </summary>
    public void SetQuorumDescriber(IQuorumDescriber quorum) => _quorum = quorum;

    // The rights to the quorum and the record of its changes (#347); one that allows everything and records nothing
    // in a host that has set none.
    private QuorumAccess _access = new(authorizer: null, audit: null);

    /// <summary>Sets the rights to the quorum and the audit log its changes are recorded in.</summary>
    public void SetQuorumAccess(QuorumAccess access) => _access = access;

    private static QuorumCaller CallerOf(RequestContext context) =>
        new(context.ConnectionState.AuthenticatedUser, context.ConnectionState.ClientHost, context.ClientId);

    public IEnumerable<ApiKey> SupportedApiKeys =>
    [
        ApiKey.Vote,
        ApiKey.BeginQuorumEpoch,
        ApiKey.EndQuorumEpoch,
        ApiKey.DescribeQuorum,
        ApiKey.FetchSnapshot,
        // KIP-853 voter-change RPCs. Surgewave advertises the API and registers
        // a handler so admin tools see a precise error code rather than the
        // generic UNSUPPORTED_VERSION; the underlying online-reconfiguration
        // protocol is not implemented yet, so the handler returns
        // UnsupportedVersion with a stable message documenting the
        // limitation. Static voter sets (the broker's startup config) work
        // unchanged through Vote / BeginQuorumEpoch / DescribeQuorum.
        ApiKey.AddRaftVoter,
        ApiKey.RemoveRaftVoter,
        ApiKey.UpdateRaftVoter,
    ];

    public RaftApiHandler(
        IBrokerConfigView config,
        RaftNode? raftNode,
        RaftPersistence? raftPersistence,
        ClusterState clusterState,
        ILogger<RaftApiHandler> logger)
    {
        _config = config;
        _raftNode = raftNode;
        _raftPersistence = raftPersistence;
        _clusterState = clusterState;
        _logger = logger;
    }

    /// <summary>
    /// Sets the cluster of a host that builds it after its handlers, as the embedded runtime does.
    /// </summary>
    public void SetCluster(RaftNode raftNode, RaftPersistence? raftPersistence, ClusterState clusterState)
    {
        _raftNode = raftNode;
        _raftPersistence = raftPersistence;
        _clusterState = clusterState;
    }

    public async Task<KafkaResponse> HandleAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        // The changes of the voters (KIP-853, #341) are the leader's to make: handed to it from whichever broker is
        // asked, as Kafka's brokers forward them to the active controller.
        switch (request)
        {
            case AddRaftVoterRequest addRaftVoterRequest:
                return await HandleAddRaftVoterAsync(addRaftVoterRequest, CallerOf(context), cancellationToken).ConfigureAwait(false);
            case RemoveRaftVoterRequest removeRaftVoterRequest:
                return await HandleRemoveRaftVoterAsync(removeRaftVoterRequest, CallerOf(context), cancellationToken).ConfigureAwait(false);
            case UpdateRaftVoterRequest updateRaftVoterRequest:
                return await HandleUpdateRaftVoterAsync(updateRaftVoterRequest, CallerOf(context), cancellationToken).ConfigureAwait(false);
            case DescribeQuorumRequest describeQuorumRequest when !_access.MayDescribe(CallerOf(context)):
                return DescribeQuorumRefused(describeQuorumRequest, QuorumAccess.Refusal(CallerOf(context), change: false));
        }

        // Raft consensus APIs require consensus to be enabled
        if (_raftNode == null)
        {
            return CreateNotControllerResponse(request);
        }

        return request switch
        {
            VoteRequest voteRequest => await HandleVoteAsync(voteRequest, cancellationToken),
            BeginQuorumEpochRequest beginQuorumEpochRequest => HandleBeginQuorumEpoch(beginQuorumEpochRequest),
            EndQuorumEpochRequest endQuorumEpochRequest => await HandleEndQuorumEpochAsync(endQuorumEpochRequest, cancellationToken),
            DescribeQuorumRequest describeQuorumRequest => await HandleDescribeQuorumAsync(describeQuorumRequest, cancellationToken),
            FetchSnapshotRequest fetchSnapshotRequest => await HandleFetchSnapshotAsync(fetchSnapshotRequest, cancellationToken),
            _ => throw new NotSupportedException($"Request type {request.ApiKey} not supported by RaftApiHandler")
        };
    }

    // The changes of the metadata log's voters (KIP-853, #341). A request is checked for its shape here and handed
    // to the leader of the log, which answers when the new voter set is committed.

    private async Task<AddRaftVoterResponse> HandleAddRaftVoterAsync(AddRaftVoterRequest request, QuorumCaller caller, CancellationToken ct)
    {
        AddRaftVoterResponse Answer(ErrorCode error, string? message) => new()
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = error,
            ErrorMessage = message,
        };

        if (Denied(add: true, request.VoterId, caller) is { } denied)
            return Answer(ErrorCode.ClusterAuthorizationFailed, denied);
        if (OtherCluster(request.ClusterId))
            return Answer(ErrorCode.InconsistentClusterId, $"The request is for cluster {request.ClusterId}.");
        if (request.VoterId < 0)
            return Answer(ErrorCode.InvalidRequest, "VoterId must be non-negative.");
        if (request.Listeners.Count == 0)
            return Answer(ErrorCode.InvalidRequest, "AddRaftVoter requires at least one listener.");

        var result = await ChangeVoterAsync(new VoterChange(
            VoterChangeKind.Add,
            request.VoterId,
            request.VoterDirectoryId,
            [.. request.Listeners.Select(l => new RaftListener { Name = l.Name, Host = l.Host, Port = l.Port })],
            TimeSpan.FromMilliseconds(Math.Max(0, request.TimeoutMs)),
            request.AckWhenCommitted), ct).ConfigureAwait(false);

        LogVoterChange(nameof(ApiKey.AddRaftVoter), request.VoterId, result.Outcome);
        Record(add: true, request.VoterId, caller, result);
        return Answer(ErrorOf(result.Outcome), result.Message);
    }

    private async Task<RemoveRaftVoterResponse> HandleRemoveRaftVoterAsync(RemoveRaftVoterRequest request, QuorumCaller caller, CancellationToken ct)
    {
        RemoveRaftVoterResponse Answer(ErrorCode error, string? message) => new()
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = error,
            ErrorMessage = message,
        };

        if (Denied(add: false, request.VoterId, caller) is { } denied)
            return Answer(ErrorCode.ClusterAuthorizationFailed, denied);
        if (OtherCluster(request.ClusterId))
            return Answer(ErrorCode.InconsistentClusterId, $"The request is for cluster {request.ClusterId}.");
        if (request.VoterId < 0)
            return Answer(ErrorCode.InvalidRequest, "VoterId must be non-negative.");

        // The request names no time: the leader's configured one.
        var result = await ChangeVoterAsync(
            new VoterChange(VoterChangeKind.Remove, request.VoterId, request.VoterDirectoryId, [], TimeSpan.Zero), ct).ConfigureAwait(false);

        LogVoterChange(nameof(ApiKey.RemoveRaftVoter), request.VoterId, result.Outcome);
        Record(add: false, request.VoterId, caller, result);
        return Answer(ErrorOf(result.Outcome), result.Message);
    }

    private async Task<UpdateRaftVoterResponse> HandleUpdateRaftVoterAsync(UpdateRaftVoterRequest request, QuorumCaller caller, CancellationToken ct)
    {
        UpdateRaftVoterResponse Answer(ErrorCode error, VoterChangeResult? result = null) => new()
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = error,
            CurrentLeader = result is { LeaderId: >= 0 } known
                ? new UpdateRaftVoterResponse.CurrentLeaderInfo
                {
                    LeaderId = known.LeaderId,
                    LeaderEpoch = known.LeaderEpoch,
                    Host = _clusterState.GetBroker(known.LeaderId)?.Host ?? string.Empty,
                    Port = _clusterState.GetBroker(known.LeaderId)?.ReplicationPort ?? -1,
                }
                : null,
        };

        // The response has no place for a reason.
        if (!_access.MayChange(caller))
            return Answer(ErrorCode.ClusterAuthorizationFailed);
        if (OtherCluster(request.ClusterId))
            return Answer(ErrorCode.InconsistentClusterId);
        if (request.VoterId < 0 || request.Listeners.Count == 0)
            return Answer(ErrorCode.InvalidRequest);

        var result = await ChangeVoterAsync(new VoterChange(
            VoterChangeKind.Update,
            request.VoterId,
            request.VoterDirectoryId,
            [.. request.Listeners.Select(l => new RaftListener { Name = l.Name, Host = l.Host, Port = l.Port })],
            TimeSpan.Zero), ct).ConfigureAwait(false);

        LogVoterChange(nameof(ApiKey.UpdateRaftVoter), request.VoterId, result.Outcome);
        return Answer(ErrorOf(result.Outcome), result);
    }

    // A caller without the right to change the voters is told so, and that it asked is recorded: null for one that
    // has it. Asked before anything else of the request is looked at, so that a caller without it learns nothing.
    private string? Denied(bool add, int nodeId, QuorumCaller caller)
    {
        if (_access.MayChange(caller))
            return null;

        var refusal = QuorumAccess.Refusal(caller, change: true);
        _access.RecordChange(add, nodeId, caller, nameof(ErrorCode.ClusterAuthorizationFailed), done: false, refusal);
        return refusal;
    }

    private void Record(bool add, int nodeId, QuorumCaller caller, VoterChangeResult result) =>
        _access.RecordChange(
            add, nodeId, caller, result.Outcome.ToString(), result.Outcome == VoterChangeOutcome.Done, result.Message);

    // By the cluster controller, which hands the change to the leader where this broker is none; by this node
    // alone in a host that has set none.
    private Task<VoterChangeResult> ChangeVoterAsync(VoterChange change, CancellationToken ct)
        => _quorum is not null
            ? _quorum.ChangeVoterAsync(change, ct)
            : _raftNode is not null
                ? _raftNode.ChangeVoterAsync(change, ct)
                : Task.FromResult(new VoterChangeResult(VoterChangeOutcome.NotLeader, "This broker has no metadata log.", -1, -1));

    private bool OtherCluster(string? clusterId)
        => !string.IsNullOrEmpty(clusterId) && !string.IsNullOrEmpty(_config.ClusterId) && clusterId != _config.ClusterId;

    // Kafka's error for each way a change ends (KafkaRaftClient's answers to the three requests).
    private static ErrorCode ErrorOf(VoterChangeOutcome outcome) => outcome switch
    {
        VoterChangeOutcome.Done => ErrorCode.None,
        VoterChangeOutcome.NotLeader => ErrorCode.NotLeaderForPartition,
        VoterChangeOutcome.TimedOut => ErrorCode.RequestTimedOut,
        VoterChangeOutcome.DuplicateVoter => ErrorCode.DuplicateVoter,
        VoterChangeOutcome.VoterNotFound => ErrorCode.VoterNotFound,
        _ => ErrorCode.InvalidRequest,
    };

    [LoggerMessage(Level = LogLevel.Information, Message = "{Api} for node {VoterId}: {Outcome}")]
    private partial void LogVoterChange(string api, int voterId, VoterChangeOutcome outcome);

    /// <summary>
    /// Handle Vote request - candidate requests votes for leader election.
    /// Maps to internal Raft RequestVote RPC.
    /// </summary>
    private async Task<VoteResponse> HandleVoteAsync(VoteRequest request, CancellationToken ct)
    {
        LogVoteRequestReceived(request.ClusterId);

        // Validate cluster ID if provided
        if (!string.IsNullOrEmpty(request.ClusterId) &&
            !string.IsNullOrEmpty(_config.ClusterId) &&
            request.ClusterId != _config.ClusterId)
        {
            LogClusterIdMismatch(request.ClusterId, _config.ClusterId);
            return CreateVoteErrorResponse(request, ErrorCode.InconsistentClusterId);
        }

        var topics = new List<VoteResponse.TopicData>();

        foreach (var topic in request.Topics)
        {
            var partitions = new List<VoteResponse.PartitionData>();

            foreach (var partition in topic.Partitions)
            {
                // Only handle the metadata partition
                if (topic.TopicName != MetadataTopicName || partition.PartitionIndex != MetadataPartition)
                {
                    partitions.Add(new VoteResponse.PartitionData
                    {
                        PartitionIndex = partition.PartitionIndex,
                        ErrorCode = ErrorCode.UnknownTopicOrPartition,
                        LeaderId = -1,
                        LeaderEpoch = -1,
                        VoteGranted = false
                    });
                    continue;
                }

                // Map Kafka Vote API to internal Raft RequestVote
                var raftRequest = new RequestVoteRequest(
                    partition.CandidateEpoch,
                    partition.CandidateId,
                    partition.LastOffset,
                    partition.LastOffsetEpoch
                );

                var raftResponse = await _raftNode!.HandleRequestVoteAsync(raftRequest, ct);

                partitions.Add(new VoteResponse.PartitionData
                {
                    PartitionIndex = partition.PartitionIndex,
                    ErrorCode = ErrorCode.None,
                    LeaderId = _raftNode.LeaderId ?? -1,
                    LeaderEpoch = _raftNode.CurrentTerm,
                    VoteGranted = raftResponse.VoteGranted
                });

                LogVoteResult(partition.CandidateId, partition.CandidateEpoch, raftResponse.VoteGranted);
            }

            topics.Add(new VoteResponse.TopicData
            {
                TopicName = topic.TopicName,
                Partitions = partitions
            });
        }

        return new VoteResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = ErrorCode.None,
            Topics = topics
        };
    }

    /// <summary>
    /// Handle BeginQuorumEpoch request - new leader notifies followers of the new epoch.
    /// </summary>
    private BeginQuorumEpochResponse HandleBeginQuorumEpoch(BeginQuorumEpochRequest request)
    {
        LogBeginQuorumEpochReceived(request.ClusterId);

        // Validate cluster ID if provided
        if (!string.IsNullOrEmpty(request.ClusterId) &&
            !string.IsNullOrEmpty(_config.ClusterId) &&
            request.ClusterId != _config.ClusterId)
        {
            LogClusterIdMismatch(request.ClusterId, _config.ClusterId);
            return CreateBeginQuorumEpochErrorResponse(request, ErrorCode.InconsistentClusterId);
        }

        var topics = new List<BeginQuorumEpochResponse.TopicData>();

        foreach (var topic in request.Topics)
        {
            var partitions = new List<BeginQuorumEpochResponse.PartitionData>();

            foreach (var partition in topic.Partitions)
            {
                // Only handle the metadata partition
                if (topic.TopicName != MetadataTopicName || partition.PartitionIndex != MetadataPartition)
                {
                    partitions.Add(new BeginQuorumEpochResponse.PartitionData
                    {
                        PartitionIndex = partition.PartitionIndex,
                        ErrorCode = ErrorCode.UnknownTopicOrPartition,
                        LeaderId = -1,
                        LeaderEpoch = -1
                    });
                    continue;
                }

                // Accept the new epoch notification - this is sent by the leader after winning election
                // The internal Raft node will recognize the leader through AppendEntries heartbeats
                LogNewEpochAcknowledged(partition.LeaderId, partition.LeaderEpoch);

                partitions.Add(new BeginQuorumEpochResponse.PartitionData
                {
                    PartitionIndex = partition.PartitionIndex,
                    ErrorCode = ErrorCode.None,
                    LeaderId = _raftNode!.LeaderId ?? partition.LeaderId,
                    LeaderEpoch = _raftNode.CurrentTerm
                });
            }

            topics.Add(new BeginQuorumEpochResponse.TopicData
            {
                TopicName = topic.TopicName,
                Partitions = partitions
            });
        }

        return new BeginQuorumEpochResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = ErrorCode.None,
            Topics = topics
        };
    }

    /// <summary>
    /// Handle EndQuorumEpoch request - leader resigns, triggers election in followers.
    /// </summary>
    private async Task<EndQuorumEpochResponse> HandleEndQuorumEpochAsync(EndQuorumEpochRequest request, CancellationToken ct)
    {
        LogEndQuorumEpochReceived(request.ClusterId);

        // Validate cluster ID if provided
        if (!string.IsNullOrEmpty(request.ClusterId) &&
            !string.IsNullOrEmpty(_config.ClusterId) &&
            request.ClusterId != _config.ClusterId)
        {
            LogClusterIdMismatch(request.ClusterId, _config.ClusterId);
            return CreateEndQuorumEpochErrorResponse(request, ErrorCode.InconsistentClusterId);
        }

        var topics = new List<EndQuorumEpochResponse.TopicData>();

        foreach (var topic in request.Topics)
        {
            var partitions = new List<EndQuorumEpochResponse.PartitionData>();

            foreach (var partition in topic.Partitions)
            {
                // Only handle the metadata partition
                if (topic.TopicName != MetadataTopicName || partition.PartitionIndex != MetadataPartition)
                {
                    partitions.Add(new EndQuorumEpochResponse.PartitionData
                    {
                        PartitionIndex = partition.PartitionIndex,
                        ErrorCode = ErrorCode.UnknownTopicOrPartition,
                        LeaderId = -1,
                        LeaderEpoch = -1
                    });
                    continue;
                }

                // Leader is resigning - if we are the leader, step down
                if (_raftNode!.IsLeader && partition.LeaderId == _config.BrokerId)
                {
                    LogLeaderResigning(partition.LeaderEpoch);
                    await _raftNode.StepDownAsync();
                }

                // The election will be triggered automatically by the Raft timeout mechanism
                // Preferred successors are hints but Raft will elect based on log completeness

                partitions.Add(new EndQuorumEpochResponse.PartitionData
                {
                    PartitionIndex = partition.PartitionIndex,
                    ErrorCode = ErrorCode.None,
                    LeaderId = _raftNode.LeaderId ?? -1,
                    LeaderEpoch = _raftNode.CurrentTerm
                });
            }

            topics.Add(new EndQuorumEpochResponse.TopicData
            {
                TopicName = topic.TopicName,
                Partitions = partitions
            });
        }

        return new EndQuorumEpochResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = ErrorCode.None,
            Topics = topics
        };
    }

    /// <summary>
    /// Handle DescribeQuorum request - return current quorum state for monitoring.
    /// </summary>
    /// <summary>
    /// The quorum of the metadata log as its leader knows it (#340): leader, term, high watermark, and how far each
    /// voter and observer is.
    /// </summary>
    /// <remarks>
    /// Only the leader knows how far the others are. Every broker answered from what it held itself, which on a
    /// follower is nothing: Kafka's brokers forward the request to the active controller, and so does this one. The
    /// voters are those the Raft node has, whether or not the cluster state has a broker for each; they were the
    /// registered brokers that are also Raft peers.
    /// </remarks>
    private async Task<DescribeQuorumResponse> HandleDescribeQuorumAsync(DescribeQuorumRequest request, CancellationToken ct)
    {
        LogDescribeQuorumReceived();

        var asked = request.Topics.Any(t => t.TopicName == MetadataTopicName && t.Partitions.Any(p => p.PartitionIndex == MetadataPartition));
        var quorum = !asked
            ? null
            : _quorum is not null
                ? await _quorum.DescribeQuorumAsync(ct).ConfigureAwait(false)
                : _raftNode!.DescribeQuorum(DateTimeOffset.UtcNow);

        var topics = new List<DescribeQuorumResponse.TopicData>();
        foreach (var topic in request.Topics)
        {
            var partitions = new List<DescribeQuorumResponse.PartitionData>();
            foreach (var partition in topic.Partitions)
            {
                if (topic.TopicName != MetadataTopicName || partition.PartitionIndex != MetadataPartition)
                {
                    partitions.Add(Refused(
                        partition.PartitionIndex, ErrorCode.UnknownTopicOrPartition,
                        $"{topic.TopicName}-{partition.PartitionIndex} is not the metadata log, which is {MetadataTopicName}-{MetadataPartition}."));
                    continue;
                }

                // No leader, or none that answered: an election is under way, and asking again may find one.
                partitions.Add(quorum is null
                    ? Refused(partition.PartitionIndex, ErrorCode.NotLeaderForPartition, "No leader of the metadata log answered.")
                    : new DescribeQuorumResponse.PartitionData
                    {
                        PartitionIndex = partition.PartitionIndex,
                        ErrorCode = ErrorCode.None,
                        LeaderId = quorum.LeaderId,
                        LeaderEpoch = quorum.LeaderEpoch,
                        HighWatermark = quorum.HighWatermark,
                        CurrentVoters = [.. quorum.Voters.Select(replica => Replica(replica, quorum.VoterSet))],
                        Observers = [.. quorum.Observers.Select(replica => Replica(replica, quorum.VoterSet))],
                    });
            }

            topics.Add(new DescribeQuorumResponse.TopicData { TopicName = topic.TopicName, Partitions = partitions });
        }

        return new DescribeQuorumResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = ErrorCode.None,
            Topics = topics,
            Nodes = [.. (quorum?.Voters ?? []).Select(voter => VoterNode(voter.NodeId))],
        };
    }

    private static DescribeQuorumResponse DescribeQuorumRefused(DescribeQuorumRequest request, string message) => new()
    {
        CorrelationId = request.CorrelationId,
        ApiVersion = request.ApiVersion,
        ErrorCode = ErrorCode.ClusterAuthorizationFailed,
        ErrorMessage = message,
        Topics =
        [
            .. request.Topics.Select(topic => new DescribeQuorumResponse.TopicData
            {
                TopicName = topic.TopicName,
                Partitions = [.. topic.Partitions.Select(p => Refused(p.PartitionIndex, ErrorCode.ClusterAuthorizationFailed, message))],
            }),
        ],
        Nodes = [],
    };

    private static DescribeQuorumResponse.PartitionData Refused(int partition, ErrorCode error, string message) => new()
    {
        PartitionIndex = partition,
        ErrorCode = error,
        ErrorMessage = message,
        LeaderId = -1,
        LeaderEpoch = -1,
        HighWatermark = -1,
        CurrentVoters = [],
        Observers = [],
    };

    // With the directory id a change of the voters named for it (#341), else the one its broker registered with
    // (#347); the zero id for a node that has none.
    // The voter set is the leader's, which comes with its description.
    private DescribeQuorumResponse.ReplicaState Replica(QuorumReplica replica, RaftConfiguration? voterSet) => new()
    {
        ReplicaId = replica.NodeId,
        ReplicaDirectoryId = VoterDirectories.Of(voterSet, _clusterState, replica.NodeId),
        LogEndOffset = replica.LogEndOffset,
        LastFetchTimestamp = replica.LastFetchTimestamp,
        LastCaughtUpTimestamp = replica.LastCaughtUpTimestamp,
    };

    // A voter with the endpoint the metadata log is replicated over, where the cluster state has a broker for it.
    private DescribeQuorumResponse.Node VoterNode(int nodeId) => new()
    {
        NodeId = nodeId,
        Listeners = _clusterState.GetBroker(nodeId) is { } broker
            ? [new DescribeQuorumResponse.Listener { Name = QuorumListenerName, Host = broker.Host, Port = (ushort)broker.ReplicationPort }]
            : [],
    };

    /// <summary>
    /// Handle FetchSnapshot request - return snapshot data for followers catching up.
    /// </summary>
    private async Task<FetchSnapshotResponse> HandleFetchSnapshotAsync(FetchSnapshotRequest request, CancellationToken ct)
    {
        LogFetchSnapshotReceived(request.ReplicaId);

        // Validate cluster ID if provided (v1+)
        if (!string.IsNullOrEmpty(request.ClusterId) &&
            !string.IsNullOrEmpty(_config.ClusterId) &&
            request.ClusterId != _config.ClusterId)
        {
            LogClusterIdMismatch(request.ClusterId, _config.ClusterId);
            return new FetchSnapshotResponse
            {
                CorrelationId = request.CorrelationId,
                ApiVersion = request.ApiVersion,
                ThrottleTimeMs = 0,
                ErrorCode = ErrorCode.InconsistentClusterId,
                Topics = []
            };
        }

        var topics = new List<FetchSnapshotResponse.TopicSnapshot>();

        foreach (var topic in request.Topics)
        {
            var partitions = new List<FetchSnapshotResponse.PartitionSnapshot>();

            foreach (var partition in topic.Partitions)
            {
                // Only handle the metadata partition
                if (topic.Name != MetadataTopicName || partition.Partition != MetadataPartition)
                {
                    partitions.Add(new FetchSnapshotResponse.PartitionSnapshot
                    {
                        Index = partition.Partition,
                        ErrorCode = ErrorCode.UnknownTopicOrPartition,
                        SnapshotId = new FetchSnapshotResponse.SnapshotId
                        {
                            EndOffset = 0,
                            Epoch = 0
                        },
                        Size = 0,
                        Position = 0,
                        UnalignedRecords = null
                    });
                    continue;
                }

                // Check if we have the requested snapshot
                if (_raftPersistence == null)
                {
                    partitions.Add(new FetchSnapshotResponse.PartitionSnapshot
                    {
                        Index = partition.Partition,
                        ErrorCode = ErrorCode.SnapshotNotFound,
                        SnapshotId = new FetchSnapshotResponse.SnapshotId
                        {
                            EndOffset = partition.SnapshotId.EndOffset,
                            Epoch = partition.SnapshotId.Epoch
                        },
                        Size = 0,
                        Position = 0,
                        UnalignedRecords = null
                    });
                    continue;
                }

                // Try to load snapshot
                var snapshot = await _raftPersistence.LoadSnapshotAsync(
                    partition.SnapshotId.EndOffset,
                    partition.SnapshotId.Epoch,
                    ct);

                if (snapshot == null)
                {
                    partitions.Add(new FetchSnapshotResponse.PartitionSnapshot
                    {
                        Index = partition.Partition,
                        ErrorCode = ErrorCode.SnapshotNotFound,
                        SnapshotId = new FetchSnapshotResponse.SnapshotId
                        {
                            EndOffset = partition.SnapshotId.EndOffset,
                            Epoch = partition.SnapshotId.Epoch
                        },
                        CurrentLeader = new FetchSnapshotResponse.LeaderIdAndEpoch
                        {
                            LeaderId = _raftNode!.LeaderId ?? -1,
                            LeaderEpoch = _raftNode.CurrentTerm
                        },
                        Size = 0,
                        Position = 0,
                        UnalignedRecords = null
                    });
                    continue;
                }

                // Calculate bytes to return based on position and MaxBytes
                var remainingBytes = snapshot.Data.Length - (int)partition.Position;
                var bytesToReturn = Math.Min(remainingBytes, request.MaxBytes);
                byte[]? data = null;

                if (bytesToReturn > 0 && partition.Position < snapshot.Data.Length)
                {
                    data = new byte[bytesToReturn];
                    Array.Copy(snapshot.Data, partition.Position, data, 0, bytesToReturn);
                }

                partitions.Add(new FetchSnapshotResponse.PartitionSnapshot
                {
                    Index = partition.Partition,
                    ErrorCode = ErrorCode.None,
                    SnapshotId = new FetchSnapshotResponse.SnapshotId
                    {
                        EndOffset = snapshot.EndOffset,
                        Epoch = snapshot.Epoch
                    },
                    CurrentLeader = new FetchSnapshotResponse.LeaderIdAndEpoch
                    {
                        LeaderId = _raftNode!.LeaderId ?? -1,
                        LeaderEpoch = _raftNode.CurrentTerm
                    },
                    Size = snapshot.Data.Length,
                    Position = partition.Position,
                    UnalignedRecords = data
                });

                LogSnapshotFetched(partition.SnapshotId.EndOffset, partition.SnapshotId.Epoch, partition.Position, bytesToReturn);
            }

            topics.Add(new FetchSnapshotResponse.TopicSnapshot
            {
                Name = topic.Name,
                Partitions = partitions
            });
        }

        return new FetchSnapshotResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = ErrorCode.None,
            Topics = topics
        };
    }

    #region Helper Methods

    private KafkaResponse CreateNotControllerResponse(KafkaRequest request)
    {
        return request switch
        {
            VoteRequest vr => CreateVoteErrorResponse(vr, ErrorCode.NotController),
            BeginQuorumEpochRequest br => CreateBeginQuorumEpochErrorResponse(br, ErrorCode.NotController),
            EndQuorumEpochRequest er => CreateEndQuorumEpochErrorResponse(er, ErrorCode.NotController),
            DescribeQuorumRequest dr => new DescribeQuorumResponse
            {
                CorrelationId = dr.CorrelationId,
                ApiVersion = dr.ApiVersion,
                ErrorCode = ErrorCode.NotController,
                Topics = []
            },
            FetchSnapshotRequest fr => new FetchSnapshotResponse
            {
                CorrelationId = fr.CorrelationId,
                ApiVersion = fr.ApiVersion,
                ThrottleTimeMs = 0,
                ErrorCode = ErrorCode.NotController,
                Topics = []
            },
            _ => throw new NotSupportedException()
        };
    }

    private static VoteResponse CreateVoteErrorResponse(VoteRequest request, ErrorCode errorCode)
    {
        return new VoteResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = errorCode,
            Topics = []
        };
    }

    private static BeginQuorumEpochResponse CreateBeginQuorumEpochErrorResponse(BeginQuorumEpochRequest request, ErrorCode errorCode)
    {
        return new BeginQuorumEpochResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = errorCode,
            Topics = []
        };
    }

    private static EndQuorumEpochResponse CreateEndQuorumEpochErrorResponse(EndQuorumEpochRequest request, ErrorCode errorCode)
    {
        return new EndQuorumEpochResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ErrorCode = errorCode,
            Topics = []
        };
    }

    #endregion

    #region Logging

    [LoggerMessage(Level = LogLevel.Debug, Message = "Received Vote request from cluster {ClusterId}")]
    private partial void LogVoteRequestReceived(string? clusterId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cluster ID mismatch: request={RequestClusterId}, local={LocalClusterId}")]
    private partial void LogClusterIdMismatch(string? requestClusterId, string? localClusterId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Vote result: candidate={CandidateId}, epoch={Epoch}, granted={Granted}")]
    private partial void LogVoteResult(int candidateId, int epoch, bool granted);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Received BeginQuorumEpoch request from cluster {ClusterId}")]
    private partial void LogBeginQuorumEpochReceived(string? clusterId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Acknowledged new epoch: leader={LeaderId}, epoch={Epoch}")]
    private partial void LogNewEpochAcknowledged(int leaderId, int epoch);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Received EndQuorumEpoch request from cluster {ClusterId}")]
    private partial void LogEndQuorumEpochReceived(string? clusterId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Leader resigning, epoch={Epoch}")]
    private partial void LogLeaderResigning(int epoch);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Received DescribeQuorum request")]
    private partial void LogDescribeQuorumReceived();

    [LoggerMessage(Level = LogLevel.Debug, Message = "Received FetchSnapshot request from replica {ReplicaId}")]
    private partial void LogFetchSnapshotReceived(int replicaId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Fetched snapshot: endOffset={EndOffset}, epoch={Epoch}, position={Position}, bytes={Bytes}")]
    private partial void LogSnapshotFetched(long endOffset, int epoch, long position, int bytes);

    #endregion
}
