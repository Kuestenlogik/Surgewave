using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Broker.Native.Operations;

/// <summary>
/// Exception thrown by operation handlers to indicate an error with a specific error code.
/// </summary>
public sealed class SurgewaveOperationException : Exception
{
    /// <summary>
    /// The Surgewave error code for this operation failure.
    /// </summary>
    public SurgewaveErrorCode ErrorCode { get; }

    /// <summary>Creates a new <see cref="SurgewaveOperationException"/> with its default message.</summary>
    public SurgewaveOperationException() : base() => ErrorCode = SurgewaveErrorCode.UnknownError;

    /// <summary>Creates a new <see cref="SurgewaveOperationException"/> with the given message.</summary>
    public SurgewaveOperationException(string message) : base(message) => ErrorCode = SurgewaveErrorCode.UnknownError;

    /// <summary>Creates a new <see cref="SurgewaveOperationException"/> with the given message and its cause.</summary>
    public SurgewaveOperationException(string message, Exception innerException) : base(message, innerException)
        => ErrorCode = SurgewaveErrorCode.UnknownError;

    /// <summary>Creates the exception with the code the client gets.</summary>
    public SurgewaveOperationException(SurgewaveErrorCode errorCode, string message) : base(message)
        => ErrorCode = errorCode;

    /// <summary>Creates the exception with the code the client gets.</summary>
    public SurgewaveOperationException(SurgewaveErrorCode errorCode, string message, Exception innerException)
        : base(message, innerException)
        => ErrorCode = errorCode;
}
