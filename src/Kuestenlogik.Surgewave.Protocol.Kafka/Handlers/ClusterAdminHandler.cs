using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;

/// <summary>
/// Wire handlers for the controller-driven cluster-admin RPCs:
/// <list type="bullet">
///   <item><c>ElectLeaders</c> (43) — preferred / unclean leader election.</item>
///   <item><c>AlterPartitionReassignments</c> (45) — schedule replica moves.</item>
///   <item><c>ListPartitionReassignments</c> (46) — observe in-flight moves.</item>
/// </list>
/// In a cluster the first two are the controller's: another broker answers them with
/// <see cref="ErrorCode.NotController"/>, and the client retries against the controller <c>Metadata</c> names.
/// A broker without a cluster is its only broker and answers as a Kafka cluster of one does (#249): every partition
/// has the one leader it can have, and there is nowhere to move a replica to.
/// </summary>
public sealed partial class ClusterAdminHandler : IKafkaRequestHandler
{
    private readonly ClusterController? _controller;
    private readonly PartitionReassignmentManager? _reassignmentManager;
    private readonly ClusterState _clusterState;
    private readonly ILogger<ClusterAdminHandler> _logger;
    private readonly LogManager? _logManager;
    private readonly int _brokerId;

    /// <inheritdoc/>
    public IEnumerable<ApiKey> SupportedApiKeys =>
    [
        ApiKey.ElectLeaders,
        ApiKey.AlterPartitionReassignments,
        ApiKey.ListPartitionReassignments,
    ];

    /// <param name="controller">The cluster's controller; null in a broker without a cluster.</param>
    /// <param name="reassignmentManager">The reassignments in flight; null where there are none to make.</param>
    /// <param name="clusterState">The cluster's partitions.</param>
    /// <param name="logger">The logger.</param>
    /// <param name="logManager">The topics of a broker without a cluster.</param>
    /// <param name="brokerId">The id of a broker without a cluster.</param>
    public ClusterAdminHandler(
        ClusterController? controller,
        PartitionReassignmentManager? reassignmentManager,
        ClusterState clusterState,
        ILogger<ClusterAdminHandler> logger,
        LogManager? logManager = null,
        int brokerId = 0)
    {
        _controller = controller;
        _reassignmentManager = reassignmentManager;
        _clusterState = clusterState;
        _logger = logger;
        _logManager = logManager;
        _brokerId = brokerId;
    }

    /// <inheritdoc/>
    public async Task<KafkaResponse> HandleAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        return request switch
        {
            ElectLeadersRequest electLeadersRequest => await HandleElectLeadersAsync(electLeadersRequest, cancellationToken),
            AlterPartitionReassignmentsRequest alterReq => await HandleAlterPartitionReassignmentsAsync(alterReq, cancellationToken),
            ListPartitionReassignmentsRequest listReq => HandleListPartitionReassignments(listReq),
            _ => throw new NotSupportedException($"Request type {request.ApiKey} not supported by ClusterAdminHandler")
        };
    }

    private async Task<ElectLeadersResponse> HandleElectLeadersAsync(ElectLeadersRequest request, CancellationToken cancellationToken)
    {
        // ElectionType: 0 = preferred replica election, 1 = unclean. A preferred election chooses among the in-sync
        // replicas and elects nobody where none can lead; only an unclean one (1) may then take a live replica that
        // is not in sync (#253).
        var unclean = request.ElectionType == 1;

        // A broker that is not the controller elects nobody; the client looks for the controller and asks it.
        if (_controller is { IsController: false })
        {
            return new ElectLeadersResponse
            {
                CorrelationId = request.CorrelationId,
                ApiVersion = request.ApiVersion,
                ThrottleTimeMs = 0,
                ErrorCode = ErrorCode.NotController,
                ReplicaElectionResults = [],
            };
        }

        // Null TopicPartitionsList means "elect for all" per Kafka spec.
        var everyPartition = request.TopicPartitionsList is not { Count: > 0 };
        var requested = ResolveRequestedTopicPartitions(request.TopicPartitionsList);

        // Group results by topic for the response shape.
        var perTopic = new Dictionary<string, List<ElectLeadersResponse.PartitionResult>>(StringComparer.Ordinal);
        foreach (var (topic, partitions) in requested)
        {
            if (!perTopic.TryGetValue(topic, out var list))
            {
                list = [];
                perTopic[topic] = list;
            }

            foreach (var partition in partitions)
            {
                var tp = new TopicPartition { Topic = topic, Partition = partition };
                ErrorCode error;
                string? message;
                try
                {
                    (error, message) = Answer(_controller is null
                        ? IsKnownWithoutCluster(tp) ? ClusterRpcStatus.ElectionNotNeeded : ClusterRpcStatus.UnknownTopicOrPartition
                        : await _controller.ElectLeaderOnRequestAsync(tp, unclean, cancellationToken).ConfigureAwait(false));
                }
                catch (Exception ex)
                {
                    LogElectLeaderFailure(ex, topic, partition);
                    error = ErrorCode.Unknown;
                    message = ex.Message;
                }

                // Asked about every partition, Kafka names those alone for which there was something to do.
                if (everyPartition && error == ErrorCode.ElectionNotNeeded)
                    continue;

                list.Add(new ElectLeadersResponse.PartitionResult
                {
                    PartitionId = partition,
                    ErrorCode = error,
                    ErrorMessage = message,
                });
            }
        }

        var results = perTopic.Where(kv => kv.Value.Count > 0).Select(kv => new ElectLeadersResponse.ReplicaElectionResult
        {
            Topic = kv.Key,
            PartitionResults = kv.Value,
        }).ToList();

        return new ElectLeadersResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = _controller is { IsController: false } ? ErrorCode.NotController : ErrorCode.None,
            ReplicaElectionResults = results,
        };
    }

    private static (ErrorCode Error, string? Message) Answer(ClusterRpcStatus status) => status switch
    {
        ClusterRpcStatus.None => (ErrorCode.None, null),
        ClusterRpcStatus.ElectionNotNeeded => (ErrorCode.ElectionNotNeeded, "Leader election not needed for topic partition."),
        ClusterRpcStatus.PreferredLeaderNotAvailable => (ErrorCode.PreferredLeaderNotAvailable, "The preferred leader was not available."),
        ClusterRpcStatus.EligibleLeadersNotAvailable => (ErrorCode.EligibleLeadersNotAvailable, "Eligible topic partition leaders are not available."),
        ClusterRpcStatus.UnknownTopicOrPartition => (ErrorCode.UnknownTopicOrPartition, "This server does not host this topic-partition."),
        ClusterRpcStatus.NotController => (ErrorCode.NotController, "This is not the correct controller for this cluster."),
        _ => (ErrorCode.Unknown, "The election failed."),
    };

    private IEnumerable<(string Topic, IEnumerable<int> Partitions)> ResolveRequestedTopicPartitions(
        List<ElectLeadersRequest.TopicPartitions>? topicPartitionsList)
    {
        if (topicPartitionsList is { Count: > 0 })
        {
            foreach (var tp in topicPartitionsList)
            {
                yield return (tp.Topic, tp.Partitions);
            }
            yield break;
        }

        if (_controller is null)
        {
            foreach (var topic in _logManager?.ListTopics() ?? [])
                yield return (topic.Name, Enumerable.Range(0, topic.PartitionCount));
            yield break;
        }

        // Null / empty → elect for every partition the cluster knows.
        var grouped = _clusterState.PartitionStates
            .GroupBy(kv => kv.Key.Topic, StringComparer.Ordinal);
        foreach (var g in grouped)
        {
            yield return (g.Key, g.Select(kv => kv.Key.Partition));
        }
    }

    private async Task<AlterPartitionReassignmentsResponse> HandleAlterPartitionReassignmentsAsync(
        AlterPartitionReassignmentsRequest request,
        CancellationToken cancellationToken)
    {
        if (_controller is { IsController: false })
        {
            return new AlterPartitionReassignmentsResponse
            {
                CorrelationId = request.CorrelationId,
                ApiVersion = request.ApiVersion,
                AllowReplicationFactorChange = request.AllowReplicationFactorChange,
                ThrottleTimeMs = 0,
                ErrorCode = ErrorCode.NotController,
                ErrorMessage = "Not the controller — retry against the broker advertised by Metadata",
                Responses = [],
            };
        }

        var topics = new List<AlterPartitionReassignmentsResponse.ReassignableTopicResponse>();
        foreach (var topic in request.Topics)
        {
            var partitions = new List<AlterPartitionReassignmentsResponse.ReassignablePartitionResponse>();
            foreach (var partition in topic.Partitions)
            {
                var tp = new TopicPartition { Topic = topic.Name, Partition = partition.PartitionIndex };
                ErrorCode error;
                string? message;
                try
                {
                    (error, message) = await ReassignAsync(tp, partition.Replicas, request.AllowReplicationFactorChange, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    LogAlterReassignmentFailure(ex);
                    (error, message) = (ErrorCode.Unknown, ex.Message);
                }

                partitions.Add(new AlterPartitionReassignmentsResponse.ReassignablePartitionResponse
                {
                    PartitionIndex = partition.PartitionIndex,
                    ErrorCode = error,
                    ErrorMessage = message,
                });
            }

            topics.Add(new AlterPartitionReassignmentsResponse.ReassignableTopicResponse { Name = topic.Name, Partitions = partitions });
        }

        return new AlterPartitionReassignmentsResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            AllowReplicationFactorChange = request.AllowReplicationFactorChange,
            ThrottleTimeMs = 0,
            ErrorCode = ErrorCode.None,
            ErrorMessage = null,
            Responses = topics,
        };
    }

    // No replicas means that the move under way is taken back (KIP-455).
    private async Task<(ErrorCode Error, string? Message)> ReassignAsync(
        TopicPartition tp, List<int>? target, bool allowReplicationFactorChange, CancellationToken cancellationToken)
    {
        if (_reassignmentManager is null)
            return ReassignWithoutCluster(tp, target);

        // The replication factor from before a move under way, as Kafka counts it.
        if (target is { Count: > 0 } && !allowReplicationFactorChange && _clusterState.GetPartitionState(tp) is { } state)
        {
            var current = _clusterState.ReplicasOf(tp).Except(state.AddingReplicas).Count();
            if (current != target.Count)
            {
                return (ErrorCode.InvalidReplicationFactor,
                    $"The replication factor is changed from {current} to {target.Count}, which the request does not allow.");
            }
        }

        var status = await _reassignmentManager.ReassignAsync(tp, target, cancellationToken).ConfigureAwait(false);
        return status switch
        {
            ClusterRpcStatus.None => (ErrorCode.None, null),
            ClusterRpcStatus.NoReassignmentInProgress => (ErrorCode.NoReassignmentInProgress, "No partition reassignment is in progress."),
            ClusterRpcStatus.InvalidReplicaAssignment when target is null => (ErrorCode.InvalidReplicaAssignment,
                "The reassignment cannot be taken back: none of the replicas from before it is in sync any more."),
            ClusterRpcStatus.UnknownTopicOrPartition or ClusterRpcStatus.EligibleLeadersNotAvailable or ClusterRpcStatus.NotController => Answer(status),
            _ => ((ErrorCode)(short)status, _reassignmentManager.GetReassignment(tp)?.ErrorMessage),
        };
    }

    private (ErrorCode Error, string? Message) ReassignWithoutCluster(TopicPartition tp, List<int>? target)
    {
        if (!IsKnownWithoutCluster(tp))
            return Answer(ClusterRpcStatus.UnknownTopicOrPartition);
        if (target is null)
            return (ErrorCode.NoReassignmentInProgress, "No partition reassignment is in progress.");
        return target is [var only] && only == _brokerId
            ? (ErrorCode.None, null)
            : (ErrorCode.InvalidReplicaAssignment, $"This broker, {_brokerId}, is the only one there is: it runs without a cluster.");
    }

    private bool IsKnownWithoutCluster(TopicPartition tp)
        => tp.Partition >= 0 && _logManager?.GetTopicMetadata(tp.Topic) is { } topic && tp.Partition < topic.PartitionCount;

    private ListPartitionReassignmentsResponse HandleListPartitionReassignments(ListPartitionReassignmentsRequest request)
    {
        if (_reassignmentManager is null)
        {
            return new ListPartitionReassignmentsResponse
            {
                CorrelationId = request.CorrelationId,
                ApiVersion = request.ApiVersion,
                ThrottleTimeMs = 0,
                ErrorCode = ErrorCode.None, // empty list is a valid answer
                ErrorMessage = null,
                Topics = [],
            };
        }

        var active = _reassignmentManager.GetActiveReassignments();

        // If the request specified a filter, narrow the projection.
        IEnumerable<Kuestenlogik.Surgewave.Clustering.Cluster.PartitionReassignmentState> filtered = active;
        if (request.Topics is { Count: > 0 })
        {
            var wanted = request.Topics.ToDictionary(
                t => t.Name,
                t => t.PartitionIndexes.Count == 0 ? null : new HashSet<int>(t.PartitionIndexes),
                StringComparer.Ordinal);
            filtered = active.Where(s =>
                wanted.TryGetValue(s.Topic, out var partitions)
                && (partitions is null || partitions.Contains(s.Partition)));
        }

        var topicGroups = filtered
            .GroupBy(s => s.Topic, StringComparer.Ordinal)
            .Select(g => new ListPartitionReassignmentsResponse.OngoingTopicReassignment
            {
                Name = g.Key,
                Partitions = g.Select(s => new ListPartitionReassignmentsResponse.OngoingPartitionReassignment
                {
                    PartitionIndex = s.Partition,
                    Replicas = s.TargetReplicas,
                    AddingReplicas = s.AddingReplicas,
                    RemovingReplicas = s.RemovingReplicas,
                }).ToList(),
            })
            .ToList();

        return new ListPartitionReassignmentsResponse
        {
            CorrelationId = request.CorrelationId,
            ApiVersion = request.ApiVersion,
            ThrottleTimeMs = 0,
            ErrorCode = ErrorCode.None,
            ErrorMessage = null,
            Topics = topicGroups,
        };
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "ElectLeader failed for {Topic}/{Partition}")]
    private partial void LogElectLeaderFailure(Exception ex, string topic, int partition);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A partition reassignment failed")]
    private partial void LogAlterReassignmentFailure(Exception ex);
}
