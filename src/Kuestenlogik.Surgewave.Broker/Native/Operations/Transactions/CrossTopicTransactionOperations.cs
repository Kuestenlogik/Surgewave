using Kuestenlogik.Surgewave.Broker.Native.Handlers;
using Kuestenlogik.Surgewave.Broker.Transactions;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Transactions;

namespace Kuestenlogik.Surgewave.Broker.Native.Operations.Transactions;

// --- Begin ---

/// <summary>
/// Result for cross-topic transaction begin operation.
/// </summary>
public readonly record struct CrossTopicTxnBeginResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required CrossTopicTxnBeginResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to begin a cross-topic transaction.
/// </summary>
public sealed class CrossTopicTxnBeginOperation : IOperationHandler<CrossTopicTxnBeginRequestPayload, CrossTopicTxnBeginResult>
{
    private readonly CrossTopicTransactionManager _manager;

    /// <summary>Creates the operation.</summary>
    public CrossTopicTxnBeginOperation(CrossTopicTransactionManager manager)
    {
        _manager = manager;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.CrossTopicTxnBegin;

    /// <inheritdoc/>
    public CrossTopicTxnBeginRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => CrossTopicTxnBeginRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in CrossTopicTxnBeginRequestPayload request) { }

    /// <inheritdoc/>
    public Task<CrossTopicTxnBeginResult> ExecuteAsync(CrossTopicTxnBeginRequestPayload request, CancellationToken cancellationToken)
    {
        TimeSpan? timeout = request.TimeoutSeconds > 0 ? TimeSpan.FromSeconds(request.TimeoutSeconds) : null;
        var txn = _manager.Begin(request.ProducerId, timeout);

        var response = new CrossTopicTxnBeginResponsePayload
        {
            ErrorCode = (ushort)SurgewaveErrorCode.None,
            TransactionId = txn.TransactionId
        };

        return Task.FromResult(new CrossTopicTxnBeginResult { Response = response, ErrorCode = SurgewaveErrorCode.None });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in CrossTopicTxnBeginResult response)
        => response.Response.WriteTo(writer);
}

// --- AddWrite ---

/// <summary>
/// Result for cross-topic transaction add write operation.
/// </summary>
public readonly record struct CrossTopicTxnAddWriteResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required CrossTopicTxnAddWriteResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to add a write to a cross-topic transaction.
/// </summary>
public sealed class CrossTopicTxnAddWriteOperation : IOperationHandler<CrossTopicTxnAddWriteRequestPayload, CrossTopicTxnAddWriteResult>
{
    private readonly CrossTopicTransactionManager _manager;

    /// <summary>Creates the operation.</summary>
    public CrossTopicTxnAddWriteOperation(CrossTopicTransactionManager manager)
    {
        _manager = manager;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.CrossTopicTxnAddWrite;

    /// <inheritdoc/>
    public CrossTopicTxnAddWriteRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => CrossTopicTxnAddWriteRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in CrossTopicTxnAddWriteRequestPayload request) { }

    /// <inheritdoc/>
    public Task<CrossTopicTxnAddWriteResult> ExecuteAsync(CrossTopicTxnAddWriteRequestPayload request, CancellationToken cancellationToken)
    {
        try
        {
            _manager.AddWrite(request.TransactionId, request.Topic, request.Partition, request.Key, request.Value);
            var txn = _manager.GetTransaction(request.TransactionId);

            var response = new CrossTopicTxnAddWriteResponsePayload
            {
                ErrorCode = (ushort)SurgewaveErrorCode.None,
                PendingWriteCount = txn?.PendingWrites.Count ?? 0
            };

            return Task.FromResult(new CrossTopicTxnAddWriteResult { Response = response, ErrorCode = SurgewaveErrorCode.None });
        }
        catch (CrossTopicWriteRefusedException ex)
        {
            var errorCode = ex.Refusal switch
            {
                CrossTopicWriteRefusal.TransactionNotFound => SurgewaveErrorCode.CrossTopicTxnNotFound,
                CrossTopicWriteRefusal.TooManyWrites => SurgewaveErrorCode.CrossTopicTxnMaxWritesExceeded,
                CrossTopicWriteRefusal.RecordWithoutKey => SurgewaveErrorCode.InvalidRecord,
                CrossTopicWriteRefusal.RecordTooLarge => SurgewaveErrorCode.MessageTooLarge,
                _ => SurgewaveErrorCode.CrossTopicTxnInvalidState,
            };
            var response = new CrossTopicTxnAddWriteResponsePayload { ErrorCode = (ushort)errorCode, PendingWriteCount = 0 };
            return Task.FromResult(new CrossTopicTxnAddWriteResult { Response = response, ErrorCode = errorCode });
        }
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in CrossTopicTxnAddWriteResult response)
        => response.Response.WriteTo(writer);
}

// --- Commit ---

/// <summary>
/// Result for cross-topic transaction commit operation.
/// </summary>
public readonly record struct CrossTopicTxnCommitResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required CrossTopicTxnCommitResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to commit a cross-topic transaction.
/// </summary>
public sealed class CrossTopicTxnCommitOperation : IOperationHandler<CrossTopicTxnCommitRequestPayload, CrossTopicTxnCommitResult>
{
    private readonly CrossTopicTransactionManager _manager;

    /// <summary>Creates the operation.</summary>
    public CrossTopicTxnCommitOperation(CrossTopicTransactionManager manager)
    {
        _manager = manager;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.CrossTopicTxnCommit;

    /// <inheritdoc/>
    public CrossTopicTxnCommitRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => CrossTopicTxnCommitRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in CrossTopicTxnCommitRequestPayload request) { }

    /// <inheritdoc/>
    public async Task<CrossTopicTxnCommitResult> ExecuteAsync(CrossTopicTxnCommitRequestPayload request, CancellationToken cancellationToken)
    {
        var result = await _manager.CommitAsync(request.TransactionId, cancellationToken);

        var errorCode = result.Success ? SurgewaveErrorCode.None : SurgewaveErrorCode.CrossTopicTxnCommitFailed;
        var response = new CrossTopicTxnCommitResponsePayload
        {
            ErrorCode = (ushort)errorCode,
            TopicsWritten = result.TopicsWritten,
            MessagesWritten = result.MessagesWritten,
            DurationMs = (long)result.Duration.TotalMilliseconds,
            Error = result.Error
        };

        return new CrossTopicTxnCommitResult { Response = response, ErrorCode = errorCode };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in CrossTopicTxnCommitResult response)
        => response.Response.WriteTo(writer);
}

// --- Abort ---

/// <summary>
/// Result for cross-topic transaction abort operation.
/// </summary>
public readonly record struct CrossTopicTxnAbortResult : IOperationResult
{
    /// <summary>The answer as it is sent.</summary>
    public required CrossTopicTxnAbortResponsePayload Response { get; init; }

    /// <inheritdoc/>
    public required SurgewaveErrorCode ErrorCode { get; init; }
}

/// <summary>
/// Operation to abort a cross-topic transaction.
/// </summary>
public sealed class CrossTopicTxnAbortOperation : IOperationHandler<CrossTopicTxnAbortRequestPayload, CrossTopicTxnAbortResult>
{
    private readonly CrossTopicTransactionManager _manager;

    /// <summary>Creates the operation.</summary>
    public CrossTopicTxnAbortOperation(CrossTopicTransactionManager manager)
    {
        _manager = manager;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.CrossTopicTxnAbort;

    /// <inheritdoc/>
    public CrossTopicTxnAbortRequestPayload ParseRequest(ref SurgewavePayloadReader reader)
        => CrossTopicTxnAbortRequestPayload.Read(ref reader);

    /// <inheritdoc/>
    public void ValidateRequest(in CrossTopicTxnAbortRequestPayload request) { }

    /// <inheritdoc/>
    public async Task<CrossTopicTxnAbortResult> ExecuteAsync(CrossTopicTxnAbortRequestPayload request, CancellationToken cancellationToken)
    {
        await _manager.AbortAsync(request.TransactionId, cancellationToken);

        var response = new CrossTopicTxnAbortResponsePayload
        {
            ErrorCode = (ushort)SurgewaveErrorCode.None
        };

        return new CrossTopicTxnAbortResult { Response = response, ErrorCode = SurgewaveErrorCode.None };
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in CrossTopicTxnAbortResult response)
        => response.Response.WriteTo(writer);
}
