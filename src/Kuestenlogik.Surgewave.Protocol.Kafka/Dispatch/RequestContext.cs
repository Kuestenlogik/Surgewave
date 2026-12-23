namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Context for request processing, providing access to connection state and shared dependencies.
/// </summary>
public sealed class RequestContext
{
    /// <summary>The state of the connection the request came over.</summary>
    public required ConnectionState ConnectionState { get; init; }

    /// <summary>The name the client goes by.</summary>
    public required string ClientId { get; init; }
}
