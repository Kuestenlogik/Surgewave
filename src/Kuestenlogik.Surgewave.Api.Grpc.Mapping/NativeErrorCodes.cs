using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Api.Grpc.Mapping;

/// <summary>
/// The error codes of the native protocol in those of the gRPC API (#145). The two number the same errors differently:
/// a cast from one to the other names another error.
/// </summary>
public static class NativeErrorCodes
{
    /// <summary>The code of the API for <paramref name="error"/>, <see cref="ErrorCode.Unknown"/> where it has none.</summary>
    public static ErrorCode ToGrpc(this SurgewaveErrorCode error) => error switch
    {
        SurgewaveErrorCode.None => ErrorCode.None,
        SurgewaveErrorCode.InvalidRequest => ErrorCode.InvalidRequest,
        SurgewaveErrorCode.TopicNotFound or SurgewaveErrorCode.PartitionNotFound => ErrorCode.UnknownTopicOrPartition,
        SurgewaveErrorCode.NotLeader => ErrorCode.NotLeaderForPartition,
        SurgewaveErrorCode.AuthorizationFailed or SurgewaveErrorCode.GroupAuthorizationFailed => ErrorCode.AclDenied,
        SurgewaveErrorCode.InvalidOffset => ErrorCode.OffsetOutOfRange,
        SurgewaveErrorCode.MessageTooLarge => ErrorCode.MessageTooLarge,
        SurgewaveErrorCode.GroupNotFound => ErrorCode.GroupNotFound,
        SurgewaveErrorCode.RebalanceInProgress => ErrorCode.RebalanceInProgress,
        SurgewaveErrorCode.Timeout => ErrorCode.RequestTimedOut,
        SurgewaveErrorCode.UnknownMemberId => ErrorCode.UnknownMemberId,
        SurgewaveErrorCode.IllegalGeneration => ErrorCode.IllegalGeneration,
        SurgewaveErrorCode.GroupNotEmpty => ErrorCode.GroupNotEmpty,
        SurgewaveErrorCode.NotCoordinator => ErrorCode.NotCoordinator,
        SurgewaveErrorCode.CoordinatorNotAvailable => ErrorCode.CoordinatorNotAvailable,
        SurgewaveErrorCode.InvalidRecord => ErrorCode.InvalidRecord,
        SurgewaveErrorCode.InvalidProducerEpoch => ErrorCode.InvalidProducerEpoch,
        SurgewaveErrorCode.UnknownProducerId => ErrorCode.UnknownProducerId,
        SurgewaveErrorCode.InvalidTxnState => ErrorCode.InvalidTxnState,
        SurgewaveErrorCode.ConcurrentTransactions => ErrorCode.ConcurrentTransactions,
        SurgewaveErrorCode.SecurityDisabled => ErrorCode.SecurityDisabled,
        SurgewaveErrorCode.InvalidConfig => ErrorCode.InvalidConfig,
        SurgewaveErrorCode.SchemaNotFound => ErrorCode.SchemaNotFound,
        SurgewaveErrorCode.SubjectNotFound => ErrorCode.SubjectNotFound,
        SurgewaveErrorCode.IncompatibleSchema => ErrorCode.IncompatibleSchema,
        SurgewaveErrorCode.ConnectorNotFound => ErrorCode.ConnectorNotFound,
        SurgewaveErrorCode.TaskNotFound => ErrorCode.TaskNotFound,
        SurgewaveErrorCode.ConnectDisabled => ErrorCode.ConnectDisabled,
        _ => ErrorCode.Unknown,
    };

    /// <summary>The status for <paramref name="error"/>. One that the API has no code for is named in the message.</summary>
    public static ResponseStatus ToStatus(this SurgewaveErrorCode error, string? message = null) => new()
    {
        ErrorCode = error.ToGrpc(),
        ErrorMessage = message ?? (error == SurgewaveErrorCode.None ? "" : error.ToString()),
    };
}
