using System.Collections.Frozen;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Fast O(1) request dispatcher using frozen dictionary lookup.
/// No reflection - handlers are registered at startup and lookup is a simple dictionary access.
/// </summary>
public sealed class RequestDispatcher
{
    private readonly FrozenDictionary<ApiKey, IKafkaRequestHandler> _handlers;
    private readonly ILogger<RequestDispatcher>? _logger;

    /// <summary>Creates the dispatcher over the handlers of the broker.</summary>
    public RequestDispatcher(IEnumerable<IKafkaRequestHandler> handlers, ILogger<RequestDispatcher>? logger = null)
    {
        _logger = logger;
        var handlerMap = new Dictionary<ApiKey, IKafkaRequestHandler>();

        foreach (var handler in handlers)
        {
            foreach (var apiKey in handler.SupportedApiKeys)
            {
                handlerMap[apiKey] = handler;
            }
        }

        // Freeze for optimal read performance - no further modifications possible
        _handlers = handlerMap.ToFrozenDictionary();
    }

    /// <summary>
    /// Dispatch a request to the appropriate handler.
    /// O(1) lookup, no reflection, no allocation.
    /// </summary>
    public Task<KafkaResponse> DispatchAsync(KafkaRequest request, RequestContext context, CancellationToken cancellationToken)
    {
        if (_logger is not null)
            Log.DispatchingRequest(_logger, request.ApiKey, request.CorrelationId);

        if (_handlers.TryGetValue(request.ApiKey, out var handler))
        {
            return handler.HandleAsync(request, context, cancellationToken);
        }

        // Without a handler there is no answer in the API's own form. A frame with the correlation id alone was sent
        // for it, which a Java client reads as "Buffer underflow" and keeps failing on (#249).
        throw new UnansweredApiException(request.ApiKey);
    }

    /// <summary>
    /// Check if a handler is registered for the given API key.
    /// </summary>
    public bool HasHandler(ApiKey apiKey) => _handlers.ContainsKey(apiKey);

    /// <summary>
    /// Return a NEW dispatcher containing this dispatcher's handlers plus the
    /// given one (its ApiKeys win on overlap). Used at startup to add the
    /// inter-broker handler once the cluster components exist, since the frozen
    /// map cannot be mutated in place (#69).
    /// </summary>
    public RequestDispatcher WithAdditionalHandler(IKafkaRequestHandler handler)
    {
        var handlers = _handlers.Values.Distinct().Append(handler);
        return new RequestDispatcher(handlers, _logger);
    }
}
