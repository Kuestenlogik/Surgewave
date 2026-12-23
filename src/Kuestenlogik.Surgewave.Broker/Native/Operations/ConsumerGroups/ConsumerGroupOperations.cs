using Kuestenlogik.Surgewave.Broker.Native.Coordination;
using Kuestenlogik.Surgewave.Broker.Native.Handlers;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;

namespace Kuestenlogik.Surgewave.Broker.Native.Operations.ConsumerGroups;

/// <summary>
/// Result for join group operation.
/// </summary>
public readonly record struct JoinGroupResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required JoinGroupResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to join a consumer group.
/// </summary>
public sealed class JoinGroupOperation : IOperationHandler<JoinGroupRequestPayload, JoinGroupResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public JoinGroupOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.JoinGroup;

    /// <inheritdoc/>
    public JoinGroupRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => JoinGroupRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in JoinGroupRequestPayload request) { }

    /// <inheritdoc/>
    public async Task<JoinGroupResult> ExecuteAsync(JoinGroupRequestPayload request, CancellationToken cancellationToken)
    {
        var protocols = new List<Coordination.GroupProtocol>(request.Protocols.Length);
        foreach (var p in request.Protocols)
            protocols.Add(new Coordination.GroupProtocol(p.Name, p.Metadata));

        var result = await _groupCoordinator.JoinGroupAsync(
            request.GroupId, request.MemberId, request.GroupInstanceId, request.ClientId,
            request.ProtocolType, request.SessionTimeoutMs, request.RebalanceTimeoutMs, protocols, cancellationToken).ConfigureAwait(false);

        var members = new JoinGroupMemberPayload[result.Members.Count];
        for (int i = 0; i < result.Members.Count; i++)
        {
            members[i] = new JoinGroupMemberPayload
            {
                MemberId = result.Members[i].MemberId,
                GroupInstanceId = result.Members[i].GroupInstanceId,
                Metadata = result.Members[i].Metadata
            };
        }

        var response = new JoinGroupResponsePayload
        {
            ErrorCode = (ushort)result.ErrorCode,
            GenerationId = result.GenerationId,
            ProtocolName = result.ProtocolName,
            LeaderId = result.LeaderId,
            MemberId = result.MemberId,
            Members = members
        };

        return new JoinGroupResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in JoinGroupResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for sync group operation.
/// </summary>
public readonly record struct SyncGroupResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required SyncGroupResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to sync a consumer group.
/// </summary>
public sealed class SyncGroupOperation : IOperationHandler<SyncGroupRequestPayload, SyncGroupResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public SyncGroupOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.SyncGroup;

    /// <inheritdoc/>
    public SyncGroupRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => SyncGroupRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in SyncGroupRequestPayload request) { }

    /// <inheritdoc/>
    public async Task<SyncGroupResult> ExecuteAsync(SyncGroupRequestPayload request, CancellationToken cancellationToken)
    {
        var assignments = new List<MemberAssignment>(request.Assignments.Length);
        foreach (var a in request.Assignments)
            assignments.Add(new MemberAssignment(a.MemberId, a.Assignment));

        var result = await _groupCoordinator.SyncGroupAsync(
            request.GroupId, request.MemberId, request.GenerationId, assignments, cancellationToken).ConfigureAwait(false);

        var response = new SyncGroupResponsePayload
        {
            ErrorCode = (ushort)result.ErrorCode,
            Assignment = result.Assignment
        };

        return new SyncGroupResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in SyncGroupResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for heartbeat operation.
/// </summary>
public readonly record struct HeartbeatResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required HeartbeatResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to send heartbeat.
/// </summary>
public sealed class HeartbeatOperation : IOperationHandler<HeartbeatRequestPayload, HeartbeatResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public HeartbeatOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.Heartbeat;

    /// <inheritdoc/>
    public HeartbeatRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => HeartbeatRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in HeartbeatRequestPayload request) { }

    /// <inheritdoc/>
    public Task<HeartbeatResult> ExecuteAsync(HeartbeatRequestPayload request, CancellationToken cancellationToken)
    {
        var result = _groupCoordinator.Heartbeat(request.GroupId, request.MemberId, request.GenerationId);

        var response = new HeartbeatResponsePayload { ErrorCode = (ushort)result.ErrorCode };

        return Task.FromResult(new HeartbeatResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in HeartbeatResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for leave group operation.
/// </summary>
public readonly record struct LeaveGroupResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required LeaveGroupResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to leave a consumer group.
/// </summary>
public sealed class LeaveGroupOperation : IOperationHandler<LeaveGroupRequestPayload, LeaveGroupResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public LeaveGroupOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.LeaveGroup;

    /// <inheritdoc/>
    public LeaveGroupRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => LeaveGroupRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in LeaveGroupRequestPayload request) { }

    /// <inheritdoc/>
    public Task<LeaveGroupResult> ExecuteAsync(LeaveGroupRequestPayload request, CancellationToken cancellationToken)
    {
        var result = _groupCoordinator.LeaveGroup(request.GroupId, request.MemberId);

        var response = new LeaveGroupResponsePayload { ErrorCode = (ushort)result.ErrorCode };

        return Task.FromResult(new LeaveGroupResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in LeaveGroupResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for list groups operation.
/// </summary>
public readonly record struct ListGroupsResult
{
    /// <summary>The answer as it is sent.</summary>
    public required ListGroupsResponsePayload Response { get; init; }
}

/// <summary>
/// Operation to list consumer groups.
/// </summary>
public sealed class ListGroupsOperation : INoRequestOperationHandler<ListGroupsResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;
    private readonly Func<string, bool> _maySee;

    /// <summary>Creates the operation.</summary>
    /// <param name="groupCoordinator">The groups.</param>
    /// <param name="maySee">Whether the client may see the group of this name; every one if null.</param>
    public ListGroupsOperation(NativeGroupCoordinator groupCoordinator, Func<string, bool>? maySee = null)
    {
        _groupCoordinator = groupCoordinator;
        _maySee = maySee ?? (_ => true);
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.ListGroups;

    /// <inheritdoc/>
    public Task<ListGroupsResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var groups = _groupCoordinator.ListGroups().Where(g => _maySee(g.GroupId)).ToList();

        var groupInfos = new GroupInfoPayload[groups.Count];
        for (int i = 0; i < groups.Count; i++)
        {
            groupInfos[i] = new GroupInfoPayload
            {
                GroupId = groups[i].GroupId,
                ProtocolType = groups[i].ProtocolType,
                State = groups[i].State
            };
        }

        var response = new ListGroupsResponsePayload
        {
            ErrorCode = 0,
            Groups = groupInfos
        };

        return Task.FromResult(new ListGroupsResult { Response = response });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in ListGroupsResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for describe group operation.
/// </summary>
public readonly record struct DescribeGroupResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required DescribeGroupResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to describe a consumer group.
/// </summary>
public sealed class DescribeGroupOperation : IOperationHandler<DescribeGroupRequestPayload, DescribeGroupResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public DescribeGroupOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DescribeGroup;

    /// <inheritdoc/>
    public DescribeGroupRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => DescribeGroupRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in DescribeGroupRequestPayload request) { }

    /// <inheritdoc/>
    public Task<DescribeGroupResult> ExecuteAsync(DescribeGroupRequestPayload request, CancellationToken cancellationToken)
    {
        var result = _groupCoordinator.DescribeGroup(request.GroupId);

        var members = new GroupMemberPayload[result.Members.Count];
        for (int i = 0; i < result.Members.Count; i++)
        {
            members[i] = new GroupMemberPayload
            {
                MemberId = result.Members[i].MemberId,
                GroupInstanceId = result.Members[i].GroupInstanceId,
                ClientId = result.Members[i].ClientId,
                Metadata = result.Members[i].Metadata,
                Assignment = result.Members[i].Assignment
            };
        }

        var response = new DescribeGroupResponsePayload
        {
            ErrorCode = (ushort)result.ErrorCode,
            GroupId = result.GroupId,
            State = result.State,
            ProtocolType = result.ProtocolType,
            ProtocolName = result.ProtocolName,
            GenerationId = result.GenerationId,
            Members = members
        };

        return Task.FromResult(new DescribeGroupResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in DescribeGroupResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for delete group operation.
/// </summary>
public readonly record struct DeleteGroupResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required DeleteGroupResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to delete a consumer group.
/// </summary>
public sealed class DeleteGroupOperation : IOperationHandler<DeleteGroupRequestPayload, DeleteGroupResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;

    /// <summary>Creates the operation.</summary>
    public DeleteGroupOperation(NativeGroupCoordinator groupCoordinator) => _groupCoordinator = groupCoordinator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DeleteGroup;

    /// <inheritdoc/>
    public DeleteGroupRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => DeleteGroupRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in DeleteGroupRequestPayload request) { }

    /// <inheritdoc/>
    public Task<DeleteGroupResult> ExecuteAsync(DeleteGroupRequestPayload request, CancellationToken cancellationToken)
    {
        var result = _groupCoordinator.DeleteGroup(request.GroupId);

        var response = new DeleteGroupResponsePayload { ErrorCode = (ushort)result.ErrorCode };

        return Task.FromResult(new DeleteGroupResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in DeleteGroupResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for find coordinator operation.
/// </summary>
public readonly record struct FindCoordinatorResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required FindCoordinatorResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to find coordinator.
/// </summary>
public sealed class FindCoordinatorOperation : IOperationHandler<FindCoordinatorRequestPayload, FindCoordinatorResult>
{
    private readonly NativeGroupCoordinator _groupCoordinator;
    private readonly NativeRequestContext _context;

    private readonly Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView? _cluster;

    /// <summary>Creates the operation.</summary>
    public FindCoordinatorOperation(
        NativeGroupCoordinator groupCoordinator,
        NativeRequestContext context,
        Kuestenlogik.Surgewave.Clustering.Cluster.ClusterView? cluster = null)
    {
        _cluster = cluster;
        _groupCoordinator = groupCoordinator;
        _context = context;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.FindCoordinator;

    /// <inheritdoc/>
    public FindCoordinatorRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => FindCoordinatorRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in FindCoordinatorRequestPayload request) { }

    /// <inheritdoc/>
    public Task<FindCoordinatorResult> ExecuteAsync(FindCoordinatorRequestPayload request, CancellationToken cancellationToken)
    {
        var result = _groupCoordinator.FindCoordinator(request.Key, request.KeyType);

        // Where the coordinator is, as the client reaches it from the listener it came in on (#273). It used to be this
        // broker's own address next to the coordinator's id.
        var (host, port) = result.CoordinatorId == _context.Config.BrokerId
            ? _context.Config.EndpointFor(_context.Listener)
            : _cluster?.Broker(result.CoordinatorId)?.EndpointFor(_context.Listener)
                ?? (result.Host ?? string.Empty, result.Port);
        var response = new FindCoordinatorResponsePayload
        {
            ErrorCode = (ushort)result.ErrorCode,
            CoordinatorId = result.CoordinatorId,
            Host = host,
            Port = port
        };

        return Task.FromResult(new FindCoordinatorResult
        {
            Response = response,
            ErrorCode = (SurgewaveErrorCode)result.ErrorCode
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in FindCoordinatorResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for get group lag operation.
/// </summary>
public readonly record struct GetGroupLagResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required GetGroupLagResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to get the lag of a single consumer group.
/// </summary>
public sealed class GetGroupLagOperation : IOperationHandler<GetGroupLagRequestPayload, GetGroupLagResult>
{
    private readonly Core.Monitoring.ILagCalculator _lagCalculator;

    /// <summary>Creates the operation.</summary>
    public GetGroupLagOperation(Core.Monitoring.ILagCalculator lagCalculator) => _lagCalculator = lagCalculator;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetGroupLag;

    /// <inheritdoc/>
    public GetGroupLagRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => GetGroupLagRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in GetGroupLagRequestPayload request) { }

    /// <inheritdoc/>
    public Task<GetGroupLagResult> ExecuteAsync(GetGroupLagRequestPayload request, CancellationToken cancellationToken)
    {
        var info = _lagCalculator.GetGroupLag(request.GroupId);
        if (info is null)
        {
            return Task.FromResult(new GetGroupLagResult
            {
                Response = new GetGroupLagResponsePayload
                {
                    ErrorCode = (ushort)SurgewaveErrorCode.GroupNotFound,
                    GroupId = request.GroupId,
                    State = "",
                    Topics = []
                },
                ErrorCode = SurgewaveErrorCode.GroupNotFound
            });
        }

        var topics = new TopicLagPayload[info.Topics.Count];
        for (int i = 0; i < info.Topics.Count; i++)
        {
            var topic = info.Topics[i];
            var partitions = new PartitionLagPayload[topic.Partitions.Count];
            for (int j = 0; j < topic.Partitions.Count; j++)
            {
                var p = topic.Partitions[j];
                partitions[j] = new PartitionLagPayload
                {
                    Partition = p.Partition,
                    CommittedOffset = p.CommittedOffset,
                    HighWatermark = p.HighWatermark,
                    Lag = p.Lag,
                    LogStartOffset = p.LogStartOffset
                };
            }

            topics[i] = new TopicLagPayload
            {
                Topic = topic.Topic,
                TotalLag = topic.TotalLag,
                Partitions = partitions
            };
        }

        var response = new GetGroupLagResponsePayload
        {
            ErrorCode = 0,
            GroupId = info.GroupId,
            State = info.State,
            TotalLag = info.TotalLag,
            PartitionCount = info.PartitionCount,
            MemberCount = info.MemberCount,
            Topics = topics
        };

        return Task.FromResult(new GetGroupLagResult
        {
            Response = response,
            ErrorCode = SurgewaveErrorCode.None
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetGroupLagResult response)
        => response.Response.WriteTo(writer);
}

/// <summary>
/// Result for get lag summary operation.
/// </summary>
public readonly record struct GetLagSummaryResult
{
    /// <summary>The answer as it is sent.</summary>
    public required GetLagSummaryResponsePayload Response { get; init; }
}

/// <summary>
/// Operation to get the lag summary across all consumer groups.
/// </summary>
public sealed class GetLagSummaryOperation : INoRequestOperationHandler<GetLagSummaryResult>
{
    private readonly Core.Monitoring.ILagCalculator _lagCalculator;
    private readonly Func<string, bool> _maySee;

    /// <summary>Creates the operation.</summary>
    /// <param name="lagCalculator">The lag of the groups.</param>
    /// <param name="maySee">Whether the client may see the group of this name; every one if null.</param>
    public GetLagSummaryOperation(Core.Monitoring.ILagCalculator lagCalculator, Func<string, bool>? maySee = null)
    {
        _lagCalculator = lagCalculator;
        _maySee = maySee ?? (_ => true);
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetLagSummary;

    /// <inheritdoc/>
    public Task<GetLagSummaryResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var summary = Core.Monitoring.LagSummary.Of([.. _lagCalculator.GetLagSummary().Groups.Where(g => _maySee(g.GroupId))]);

        var groups = new LagSummaryGroupPayload[summary.Groups.Count];
        for (int i = 0; i < summary.Groups.Count; i++)
        {
            var g = summary.Groups[i];
            groups[i] = new LagSummaryGroupPayload
            {
                GroupId = g.GroupId,
                State = g.State,
                TotalLag = g.TotalLag,
                PartitionCount = g.PartitionCount,
                MemberCount = g.MemberCount
            };
        }

        var response = new GetLagSummaryResponsePayload
        {
            ErrorCode = 0,
            GroupCount = summary.GroupCount,
            GroupsWithHighLag = summary.GroupsWithHighLag,
            TotalLag = summary.TotalLag,
            MaxLag = summary.MaxLag,
            MaxLagGroup = summary.MaxLagGroup,
            Groups = groups
        };

        return Task.FromResult(new GetLagSummaryResult { Response = response });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetLagSummaryResult response)
        => response.Response.WriteTo(writer);
}
