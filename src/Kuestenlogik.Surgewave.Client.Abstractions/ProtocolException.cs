using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// Exception thrown when a native protocol operation fails.
/// </summary>
public class ProtocolException : SurgewaveClientException
{
    /// <summary>
    /// The operation that failed.
    /// </summary>
    public SurgewaveOpCode Operation { get; }

    /// <summary>
    /// The error code returned by the broker.
    /// </summary>
    public SurgewaveErrorCode ErrorCode { get; }

    /// <summary>Creates a new <see cref="ProtocolException"/> with its default message.</summary>
    public ProtocolException() { }

    /// <summary>Creates a new <see cref="ProtocolException"/> with the given message.</summary>
    public ProtocolException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="ProtocolException"/> with the given message and its cause.
    /// </summary>
    public ProtocolException(string message, Exception innerException) : base(message, innerException) { }

    /// <summary>
    /// Creates the exception for an operation the broker answered with an error, with a message made from both.
    /// </summary>
    public ProtocolException(SurgewaveOpCode operation, SurgewaveErrorCode errorCode)
        : base($"{GetOperationName(operation)} failed: {errorCode}")
    {
        Operation = operation;
        ErrorCode = errorCode;
    }

    /// <summary>
    /// Creates the exception for an operation the broker answered with an error, with the given message.
    /// </summary>
    public ProtocolException(string message, SurgewaveOpCode operation, SurgewaveErrorCode errorCode)
        : base(message)
    {
        Operation = operation;
        ErrorCode = errorCode;
    }

    private static string GetOperationName(SurgewaveOpCode opCode) => opCode switch
    {
        SurgewaveOpCode.Produce or SurgewaveOpCode.ProduceTransactional => "Send",
        SurgewaveOpCode.Fetch => "Receive",
        SurgewaveOpCode.ListOffsets => "ListOffsets",
        SurgewaveOpCode.CreateTopic => "CreateTopic",
        SurgewaveOpCode.DeleteTopic => "DeleteTopic",
        SurgewaveOpCode.GetMetadata => "GetMetadata",
        _ => opCode.ToString()
    };
}
