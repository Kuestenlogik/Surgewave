using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Streams.ExceptionHandling;

/// <summary>
/// Default production exception handler that logs and fails.
/// </summary>
public sealed class LogAndFailProductionHandler : IProductionExceptionHandler
{
    private readonly ILogger _logger;

    /// <summary>Creates a handler that logs nothing.</summary>
    public LogAndFailProductionHandler()
        : this(NullLogger.Instance)
    {
    }

    /// <summary>Creates a handler that logs.</summary>
    public LogAndFailProductionHandler(ILogger logger)
    {
        _logger = logger;
    }

    /// <inheritdoc/>
    public ProductionHandlerResponse Handle(
        string topic,
        byte[]? key,
        byte[]? value,
        Exception exception)
    {
        _logger.LogError(
            exception,
            "Production failed for topic {Topic}",
            topic);

        return ProductionHandlerResponse.Fail;
    }
}
