using Kuestenlogik.Surgewave.Broker.Native.Handlers;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Cluster;

namespace Kuestenlogik.Surgewave.Broker.Native.Operations.Cluster;

/// <summary>
/// Result for cluster info operation.
/// </summary>
public readonly record struct ClusterInfoResult
{
    /// <summary>The answer as it is sent.</summary>
    public required ClusterInfoPayload Payload { get; init; }
}

/// <summary>
/// Operation to get cluster information.
/// </summary>
public sealed class GetClusterInfoOperation : INoRequestOperationHandler<ClusterInfoResult>
{
    private readonly LogManager _logManager;
    private readonly NativeRequestContext _context;
    private readonly ClusterView? _cluster;

    /// <summary>Creates the operation.</summary>
    public GetClusterInfoOperation(LogManager logManager, NativeRequestContext context, ClusterView? cluster = null)
    {
        _logManager = logManager;
        _context = context;
        _cluster = cluster;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetClusterInfo;

    /// <inheritdoc/>
    public Task<ClusterInfoResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        // In a cluster, what the cluster knows (#272): its controller and its topics. The broker asked named itself
        // the controller and counted the topics it holds a replica of.
        IReadOnlyCollection<TopicMetadata> topics = _cluster is null ? [.. _logManager.ListTopics()] : _cluster.Topics;

        // A broker that runs alone is its own controller.
        var isController = _cluster?.IsController ?? true;

        var (host, port) = _context.Config.EndpointFor(_context.Listener);
        var payload = new ClusterInfoPayload
        {
            BrokerId = _context.Config.BrokerId,
            Host = host,
            Port = port,
            IsController = isController,
            ControllerId = _cluster?.ControllerId ?? _context.Config.BrokerId,
            ControllerEpoch = _cluster?.ControllerEpoch ?? 1,
            IsRaftLeader = isController,
            RaftTerm = _cluster?.RaftTerm ?? 1,
            TopicCount = topics.Count,
            TotalPartitions = topics.Sum(t => t.PartitionCount)
        };

        return Task.FromResult(new ClusterInfoResult { Payload = payload });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in ClusterInfoResult response)
        => response.Payload.WriteTo(writer);
}

/// <summary>
/// Result for list brokers operation.
/// </summary>
public readonly record struct ListBrokersResult
{
    /// <summary>The answer as it is sent.</summary>
    public required ListBrokersPayload Payload { get; init; }
}

/// <summary>
/// Operation to list brokers.
/// </summary>
public sealed class ListBrokersOperation : INoRequestOperationHandler<ListBrokersResult>
{
    private readonly NativeRequestContext _context;
    private readonly ClusterView? _cluster;

    /// <summary>Creates the operation.</summary>
    public ListBrokersOperation(NativeRequestContext context, ClusterView? cluster = null)
    {
        _context = context;
        _cluster = cluster;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.ListBrokers;

    /// <inheritdoc/>
    public Task<ListBrokersResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        // In a cluster, its brokers (#272), with the controller and the health this broker's failure detector holds
        // them in. A broker that runs alone, or knows no other yet, lists itself.
        // Each at the address of the listener the client came in on (#273).
        var brokers = _cluster?.Brokers ?? [];
        var (ownHost, ownPort) = _context.Config.EndpointFor(_context.Listener);

        var payload = new ListBrokersPayload
        {
            Brokers = brokers.Count > 0
                ? [.. brokers.Select(b => new BrokerInfoPayload
                {
                    BrokerId = b.Broker.BrokerId,
                    Host = b.Broker.EndpointFor(_context.Listener).Host,
                    Port = b.Broker.EndpointFor(_context.Listener).Port,
                    ReplicationPort = b.Broker.ReplicationPort,
                    IsController = b.IsController,
                    IsAlive = b.IsAlive,
                    IsFenced = b.IsFenced,
                    Rack = b.Broker.Rack
                })]
                :
                [
                    new BrokerInfoPayload
                    {
                        BrokerId = _context.Config.BrokerId,
                        Host = ownHost,
                        Port = ownPort,
                        ReplicationPort = _context.Config.ReplicationPort,
                        IsController = true,
                        IsAlive = true,
                        Rack = null
                    }
                ]
        };

        return Task.FromResult(new ListBrokersResult { Payload = payload });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in ListBrokersResult response)
        => response.Payload.WriteTo(writer);
}

/// <summary>
/// Request for alter partition reassignments.
/// </summary>
public readonly record struct AlterPartitionReassignmentsRequest
{
    /// <summary>Which partitions go to which brokers.</summary>
    public required ReassignmentPlan Plan { get; init; }
}

/// <summary>
/// Result for alter partition reassignments.
/// </summary>
public readonly record struct AlterPartitionReassignmentsResult
{
    /// <summary>Whether the move was begun.</summary>
    public required bool Success { get; init; }

    /// <summary>How many partitions move.</summary>
    public required int PartitionCount { get; init; }
}

/// <summary>
/// Operation to alter partition reassignments.
/// </summary>
public sealed class AlterPartitionReassignmentsOperation
    : IOperationHandler<AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResult>
{
    private readonly PartitionReassignmentManager? _reassignmentManager;

    /// <summary>Creates the operation.</summary>
    public AlterPartitionReassignmentsOperation(PartitionReassignmentManager? reassignmentManager)
        => _reassignmentManager = reassignmentManager;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.AlterPartitionReassignments;

    /// <inheritdoc/>
    public AlterPartitionReassignmentsRequest ParseRequest(ref SurgewavePayloadReader reader)
    {
        var partitionCount = reader.ReadInt32();
        var plan = new ReassignmentPlan { Version = 1, Partitions = [] };

        for (int i = 0; i < partitionCount; i++)
        {
            var topic = reader.ReadString() ?? string.Empty;
            var partition = reader.ReadInt32();
            var replicaCount = reader.ReadInt32();
            var replicas = new List<int>(replicaCount);

            for (int j = 0; j < replicaCount; j++)
                replicas.Add(reader.ReadInt32());

            plan.Partitions.Add(new PartitionReassignment
            {
                Topic = topic,
                Partition = partition,
                Replicas = replicas
            });
        }

        return new AlterPartitionReassignmentsRequest { Plan = plan };
    }

    /// <inheritdoc/>
    public void ValidateRequest(in AlterPartitionReassignmentsRequest request) { }

    /// <inheritdoc/>
    public async Task<AlterPartitionReassignmentsResult> ExecuteAsync(
        AlterPartitionReassignmentsRequest request,
        CancellationToken cancellationToken)
    {
        var success = _reassignmentManager != null
            && await _reassignmentManager.ExecuteReassignmentAsync(request.Plan, cancellationToken)
            && !request.Plan.Partitions.Exists(p => _reassignmentManager.GetReassignment(
                new TopicPartition { Topic = p.Topic, Partition = p.Partition })?.Status == Kuestenlogik.Surgewave.Clustering.Cluster.ReassignmentStatus.Failed);

        return new AlterPartitionReassignmentsResult
        {
            Success = success,
            PartitionCount = request.Plan.Partitions.Count
        };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in AlterPartitionReassignmentsResult response)
    {
        writer.WriteUInt8(response.Success ? (byte)1 : (byte)0);
        writer.WriteInt32(response.PartitionCount);
    }
}

/// <summary>
/// Result for list partition reassignments.
/// </summary>
public readonly record struct ListPartitionReassignmentsResult
{
    /// <summary>The partitions that are being moved.</summary>
    public required IReadOnlyList<PartitionReassignmentState> Reassignments { get; init; }
}

/// <summary>
/// Operation to list partition reassignments.
/// </summary>
public sealed class ListPartitionReassignmentsOperation : INoRequestOperationHandler<ListPartitionReassignmentsResult>
{
    private readonly PartitionReassignmentManager? _reassignmentManager;

    /// <summary>Creates the operation.</summary>
    public ListPartitionReassignmentsOperation(PartitionReassignmentManager? reassignmentManager)
        => _reassignmentManager = reassignmentManager;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.ListPartitionReassignments;

    /// <inheritdoc/>
    public Task<ListPartitionReassignmentsResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var reassignments = _reassignmentManager?.GetActiveReassignments() ?? [];
        return Task.FromResult(new ListPartitionReassignmentsResult { Reassignments = reassignments });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in ListPartitionReassignmentsResult response)
    {
        writer.WriteInt32(response.Reassignments.Count);

        foreach (var r in response.Reassignments)
        {
            writer.WriteString(r.Topic);
            writer.WriteInt32(r.Partition);
            writer.WriteUInt8((byte)r.Status);
            writer.WriteInt32(r.ProgressPercent);

            writer.WriteInt32(r.OriginalReplicas.Count);
            foreach (var replica in r.OriginalReplicas)
                writer.WriteInt32(replica);

            writer.WriteInt32(r.TargetReplicas.Count);
            foreach (var replica in r.TargetReplicas)
                writer.WriteInt32(replica);
        }
    }
}

/// <summary>
/// Request for trigger log compaction.
/// </summary>
public readonly record struct TriggerLogCompactionRequest
{
    /// <summary>The topics to compact; every one with the policy if empty.</summary>
    public required IReadOnlyCollection<string> Topics { get; init; }
}

/// <summary>
/// Result for trigger log compaction.
/// </summary>
public readonly record struct TriggerLogCompactionResult
{
    /// <summary>Whether it worked.</summary>
    public required bool Success { get; init; }

    /// <summary>Records that were removed.</summary>
    public required long RecordsRemoved { get; init; }

    /// <summary>Bytes that were removed.</summary>
    public required long BytesRemoved { get; init; }

    /// <summary>Segments that were compacted.</summary>
    public required int SegmentsCompacted { get; init; }
}

/// <summary>
/// Operation to trigger log compaction.
/// </summary>
public sealed class TriggerLogCompactionOperation
    : IOperationHandler<TriggerLogCompactionRequest, TriggerLogCompactionResult>
{
    private readonly LogManager _logManager;

    /// <summary>Creates the operation.</summary>
    public TriggerLogCompactionOperation(LogManager logManager) => _logManager = logManager;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.TriggerLogCompaction;

    /// <inheritdoc/>
    public TriggerLogCompactionRequest ParseRequest(ref SurgewavePayloadReader reader)
    {
        var topics = new HashSet<string>(StringComparer.Ordinal);
        for (var left = reader.ReadInt32(); left > 0; left--)
            topics.Add(reader.ReadString() ?? "");
        return new TriggerLogCompactionRequest { Topics = topics };
    }

    /// <inheritdoc/>
    public void ValidateRequest(in TriggerLogCompactionRequest request) { }

    /// <inheritdoc/>
    public async Task<TriggerLogCompactionResult> ExecuteAsync(
        TriggerLogCompactionRequest request,
        CancellationToken cancellationToken)
    {
        if (request.Topics.FirstOrDefault(topic => _logManager.GetTopicMetadata(topic) is null) is { } missing)
            throw new SurgewaveOperationException(SurgewaveErrorCode.TopicNotFound, $"Topic '{missing}' does not exist; nothing was compacted");
        var result = await _logManager.ApplyCompactionAsync(
            request.Topics.Count == 0 ? null : partition => request.Topics.Contains(partition.Topic), cancellationToken);
        return new TriggerLogCompactionResult
        {
            Success = true,
            RecordsRemoved = result.RecordsRemoved,
            BytesRemoved = result.BytesRemoved,
            SegmentsCompacted = result.SegmentsCompacted
        };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in TriggerLogCompactionResult response)
    {
        new CompactionResultPayload
        {
            Success = response.Success, RecordsRemoved = response.RecordsRemoved,
            BytesRemoved = response.BytesRemoved, SegmentsCompacted = response.SegmentsCompacted,
        }.WriteTo(writer);
    }
}

/// <summary>
/// Compaction status for a topic.
/// </summary>
public readonly record struct TopicCompactionStatus
{
    /// <summary>Name of the topic.</summary>
    public required string Name { get; init; }

    /// <summary>How many partitions there are.</summary>
    public required int PartitionCount { get; init; }

    /// <summary>How old records are removed: <c>delete</c>, <c>compact</c> or both.</summary>
    public required string CleanupPolicy { get; init; }

    /// <summary>How many segments the log has.</summary>
    public required int SegmentCount { get; init; }

    /// <summary>Size of the log in bytes.</summary>
    public required long TotalBytes { get; init; }
}

/// <summary>
/// Result for get compaction status.
/// </summary>
public readonly record struct GetCompactionStatusResult
{
    /// <summary>The topics.</summary>
    public required IReadOnlyList<TopicCompactionStatus> Topics { get; init; }
}

/// <summary>
/// Operation to get compaction status.
/// </summary>
public sealed class GetCompactionStatusOperation : INoRequestOperationHandler<GetCompactionStatusResult>
{
    private readonly LogManager _logManager;

    /// <summary>Creates the operation.</summary>
    public GetCompactionStatusOperation(LogManager logManager) => _logManager = logManager;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetCompactionStatus;

    /// <inheritdoc/>
    public Task<GetCompactionStatusResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var topics = _logManager.ListTopics().ToList();
        var compactableTopics = topics
            .Where(t => t.CleanupPolicy.HasFlag(CleanupPolicy.Compact))
            .ToList();

        var result = new List<TopicCompactionStatus>();

        foreach (var topic in compactableTopics)
        {
            var segmentCount = 0;
            var totalBytes = 0L;

            for (int p = 0; p < topic.PartitionCount; p++)
            {
                var log = _logManager.GetLog(new TopicPartition { Topic = topic.Name, Partition = p });
                if (log is PartitionLog pl)
                {
                    segmentCount += pl.Segments.Count;
                    totalBytes += pl.Segments.Sum(s => s.Size);
                }
                else if (log != null)
                {
                    totalBytes += log.TotalSize;
                }
            }

            result.Add(new TopicCompactionStatus
            {
                Name = topic.Name,
                PartitionCount = topic.PartitionCount,
                CleanupPolicy = topic.CleanupPolicy.ToString(),
                SegmentCount = segmentCount,
                TotalBytes = totalBytes
            });
        }

        return Task.FromResult(new GetCompactionStatusResult { Topics = result });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetCompactionStatusResult response)
    {
        writer.WriteInt32(response.Topics.Count);

        foreach (var topic in response.Topics)
        {
            writer.WriteString(topic.Name);
            writer.WriteInt32(topic.PartitionCount);
            writer.WriteString(topic.CleanupPolicy);
            writer.WriteInt32(topic.SegmentCount);
            writer.WriteInt64(topic.TotalBytes);
        }
    }
}
