using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Microsoft.AspNetCore.Http;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server;

/// <summary>An endpoint of a voter of the metadata log.</summary>
public record RaftListenerDto(string Name, string Host, int Port);

/// <summary>A node of the quorum as the leader of the metadata log knows it.</summary>
public record QuorumReplicaDto(
    int NodeId,
    Guid DirectoryId,
    long LogEndOffset,
    long LastFetchTimestamp,
    long LastCaughtUpTimestamp,
    IReadOnlyList<RaftListenerDto> Listeners);

/// <summary>The quorum of the metadata log as its leader knows it.</summary>
public record QuorumDto(
    int LeaderId,
    int LeaderEpoch,
    long HighWatermark,
    IReadOnlyList<QuorumReplicaDto> Voters,
    IReadOnlyList<QuorumReplicaDto> Observers);

/// <summary>A change of the voters of the metadata log, as it is asked for.</summary>
/// <param name="Add">True to add the node, false to remove it.</param>
/// <param name="NodeId">The node.</param>
/// <param name="DirectoryId">Its directory id; the zero id for none.</param>
/// <param name="Listeners">The endpoints of a node to add; empty for those the cluster knows the broker by.</param>
/// <param name="Timeout">How long the change may take; zero for the broker's setting.</param>
/// <param name="AwaitCommit">False to be answered once the leader has written the new voter set.</param>
public record VoterChangeDto(
    bool Add,
    int NodeId,
    Guid DirectoryId,
    IReadOnlyList<RaftListenerDto> Listeners,
    TimeSpan Timeout,
    bool AwaitCommit);

/// <summary>How a change of the voters ended.</summary>
public enum VoterChangeStatus
{
    /// <summary>The new voter set is committed, or written where the request did not wait.</summary>
    Done = 0,

    /// <summary>No leader of the metadata log took the change.</summary>
    NotLeader,

    /// <summary>The change was not made, or not committed, in its time.</summary>
    TimedOut,

    /// <summary>The node to add votes already.</summary>
    DuplicateVoter,

    /// <summary>The node to remove does not vote, or votes with another directory id.</summary>
    VoterNotFound,

    /// <summary>The change names what cannot be.</summary>
    Invalid,

    /// <summary>The caller may not change the voters.</summary>
    NotAuthorized,
}

/// <summary>Who calls: the authenticated user, null for none, and the address the call came from.</summary>
public readonly record struct QuorumCallerDto(string? User, string? Host);

/// <summary>The quorum as the leader knows it, or why the caller may not have it described.</summary>
/// <param name="Quorum">The quorum; null where no leader answered or the caller may not know it.</param>
/// <param name="Denied">The reason, for a caller that may not.</param>
public record QuorumDescribedDto(QuorumDto? Quorum, string? Denied = null);

/// <summary>The answer to a change of the voters.</summary>
public record VoterChangeResultDto(VoterChangeStatus Status, string? Message, int LeaderId, int LeaderEpoch);

/// <summary>
/// Describes the quorum of the metadata log from its leader's view for a caller that may know it.
/// </summary>
public delegate Task<QuorumDescribedDto> DescribeQuorumDelegate(QuorumCallerDto caller, CancellationToken ct);

/// <summary>Has the leader of the metadata log make a change of its voters, for a caller that may ask for it.</summary>
public delegate Task<VoterChangeResultDto> ChangeVoterDelegate(VoterChangeDto change, QuorumCallerDto caller, CancellationToken ct);

/// <summary>
/// The quorum of the metadata log and the changes of its voters (#343): what Kafka's DescribeQuorum, AddRaftVoter and
/// RemoveRaftVoter are on the Kafka port, as gRPC calls with their REST form.
/// </summary>
public partial class ClusterServiceImpl
{
    private const string NoQuorum = "This broker has no metadata log whose quorum could be described or changed.";

    private readonly DescribeQuorumDelegate? _describeQuorum;
    private readonly ChangeVoterDelegate? _changeVoter;

    /// <inheritdoc />
    public override async Task<DescribeQuorumResponse> DescribeQuorum(DescribeQuorumRequest request, ServerCallContext context)
    {
        var described = _describeQuorum is null
            ? new QuorumDescribedDto(null)
            : await _describeQuorum(CallerOf(context), context.CancellationToken).ConfigureAwait(false);
        var quorum = described.Quorum;
        if (quorum is null)
        {
            return new DescribeQuorumResponse
            {
                Status = described.Denied is { } denied
                    ? ResponseStatusFactory.Error(ErrorCode.AclDenied, denied)
                    : ResponseStatusFactory.Error(
                        ErrorCode.NotLeaderForPartition,
                        _describeQuorum is null ? NoQuorum : "No leader of the metadata log answered."),
                LeaderId = -1,
                LeaderEpoch = -1,
                HighWatermark = -1,
            };
        }

        var response = new DescribeQuorumResponse
        {
            Status = ResponseStatusFactory.Success,
            LeaderId = quorum.LeaderId,
            LeaderEpoch = quorum.LeaderEpoch,
            HighWatermark = quorum.HighWatermark,
        };
        response.Voters.AddRange(quorum.Voters.Select(ToReplica));
        response.Observers.AddRange(quorum.Observers.Select(ToReplica));
        return response;
    }

    /// <inheritdoc />
    public override Task<ChangeRaftVoterResponse> AddRaftVoter(AddRaftVoterRequest request, ServerCallContext context)
    {
        if (Refusal(request.NodeId, request.DirectoryId, request.TimeoutMs, out var directoryId) is { } refusal)
            return Task.FromResult(refusal);

        if (request.Listeners.FirstOrDefault(l => string.IsNullOrWhiteSpace(l.Host) || l.Port is <= 0 or > ushort.MaxValue) is { } unusable)
            return Task.FromResult(Refused(ErrorCode.InvalidRequest, $"The listener '{unusable.Name}' names no host and port."));

        return ChangeAsync(
            new VoterChangeDto(
                Add: true,
                request.NodeId,
                directoryId,
                [.. request.Listeners.Select(l => new RaftListenerDto(l.Name, l.Host, l.Port))],
                TimeSpan.FromMilliseconds(request.TimeoutMs),
                AwaitCommit: !request.HasAckWhenCommitted || request.AckWhenCommitted),
            context);
    }

    /// <inheritdoc />
    public override Task<ChangeRaftVoterResponse> RemoveRaftVoter(RemoveRaftVoterRequest request, ServerCallContext context)
    {
        if (Refusal(request.NodeId, request.DirectoryId, request.TimeoutMs, out var directoryId) is { } refusal)
            return Task.FromResult(refusal);

        return ChangeAsync(
            new VoterChangeDto(
                Add: false, request.NodeId, directoryId, [], TimeSpan.FromMilliseconds(request.TimeoutMs), AwaitCommit: true),
            context);
    }

    // The user the host has authenticated and the address of the peer. A call that did not come over HTTP — one a
    // test makes of the service — has neither.
    private static QuorumCallerDto CallerOf(ServerCallContext context)
    {
        var http = HttpContextOf(context);
        return new QuorumCallerDto(
            http?.User.Identity is { IsAuthenticated: true } identity ? identity.Name : null,
            http?.Connection.RemoteIpAddress?.ToString());
    }

    // GetHttpContext knows a gRPC call by its type and a transcoded one by its user state, and throws for any other:
    // there is no way to ask first that holds for both.
    private static HttpContext? HttpContextOf(ServerCallContext context)
    {
        try
        {
            return context.GetHttpContext();
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    private async Task<ChangeRaftVoterResponse> ChangeAsync(VoterChangeDto change, ServerCallContext context)
    {
        var ct = context.CancellationToken;
        if (_changeVoter is null)
            return Refused(ErrorCode.NotLeaderForPartition, NoQuorum);

        var result = await _changeVoter(change, CallerOf(context), ct).ConfigureAwait(false);
        var code = result.Status switch
        {
            VoterChangeStatus.Done => ErrorCode.None,
            VoterChangeStatus.NotLeader => ErrorCode.NotLeaderForPartition,
            VoterChangeStatus.TimedOut => ErrorCode.RequestTimedOut,
            VoterChangeStatus.DuplicateVoter => ErrorCode.DuplicateVoter,
            VoterChangeStatus.VoterNotFound => ErrorCode.VoterNotFound,
            VoterChangeStatus.NotAuthorized => ErrorCode.AclDenied,
            _ => ErrorCode.InvalidRequest,
        };

        return new ChangeRaftVoterResponse
        {
            Status = code == ErrorCode.None ? ResponseStatusFactory.Success : ResponseStatusFactory.Error(code, result.Message ?? ""),
            LeaderId = result.LeaderId,
            LeaderEpoch = result.LeaderEpoch,
        };
    }

    // What stands against a change before the leader is asked, null where nothing does.
    private static ChangeRaftVoterResponse? Refusal(int nodeId, string directory, int timeoutMs, out Guid directoryId)
    {
        directoryId = Guid.Empty;
        if (nodeId < 0)
            return Refused(ErrorCode.InvalidRequest, $"{nodeId} is no node id.");
        if (timeoutMs < 0)
            return Refused(ErrorCode.InvalidRequest, $"{timeoutMs} ms is no timeout.");
        if (!string.IsNullOrEmpty(directory) && !Guid.TryParse(directory, out directoryId))
            return Refused(ErrorCode.InvalidRequest, $"'{directory}' is no directory id: a UUID is expected.");
        return null;
    }

    private static ChangeRaftVoterResponse Refused(ErrorCode code, string message) => new()
    {
        Status = ResponseStatusFactory.Error(code, message),
        LeaderId = -1,
        LeaderEpoch = -1,
    };

    private static QuorumReplica ToReplica(QuorumReplicaDto replica)
    {
        var result = new QuorumReplica
        {
            NodeId = replica.NodeId,
            DirectoryId = replica.DirectoryId.ToString(),
            LogEndOffset = replica.LogEndOffset,
            LastFetchTimestamp = replica.LastFetchTimestamp,
            LastCaughtUpTimestamp = replica.LastCaughtUpTimestamp,
        };
        result.Listeners.AddRange(replica.Listeners.Select(l => new RaftListener { Name = l.Name, Host = l.Host, Port = l.Port }));
        return result;
    }
}
