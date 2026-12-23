using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Streams.ExceptionHandling;

/// <summary>
/// Default deserialization exception handler that logs and fails.
/// </summary>
public sealed class LogAndFailDeserializationHandler : IDeserializationExceptionHandler
{
    private readonly ILogger _logger;

    /// <summary>Creates a handler that logs nothing.</summary>
    public LogAndFailDeserializationHandler()
        : this(NullLogger.Instance)
    {
    }

    /// <summary>Creates a handler that logs.</summary>
    public LogAndFailDeserializationHandler(ILogger logger)
    {
        _logger = logger;
    }

    /// <inheritdoc/>
    public DeserializationHandlerResponse Handle(
        string topic,
        int partition,
        long offset,
        byte[]? rawKey,
        byte[]? rawValue,
        Exception exception)
    {
        _logger.LogError(
            exception,
            "Deserialization failed for record at {Topic}-{Partition}@{Offset}",
            topic,
            partition,
            offset);

        return DeserializationHandlerResponse.Fail;
    }
}
