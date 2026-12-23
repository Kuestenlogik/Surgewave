namespace Kuestenlogik.Surgewave.Clustering.Cluster;

/// <summary>
/// Represents a broker node in the cluster.
/// </summary>
public sealed record BrokerNode
{
    /// <summary>The id of the broker.</summary>
    public required int BrokerId { get; init; }

    /// <summary>The host the broker is reached at.</summary>
    public required string Host { get; init; }

    /// <summary>The port clients reach the broker at.</summary>
    public required int Port { get; init; }

    /// <summary>The rack the broker stands in, or <c>null</c>.</summary>
    public string? Rack { get; init; }

    /// <summary>
    /// The id of the broker's log directory, which it registered with (#347): the <c>directory.id</c> of the
    /// directory's <c>meta.properties</c>, and the directory id of the node as a voter of the metadata log. The zero
    /// id for a broker that registered with none.
    /// </summary>
    public Guid DirectoryId { get; init; }

    /// <summary>
    /// #60 Inc3 — the inter-broker protocol level this broker advertised at registration:
    /// <see cref="InterBrokerProtocolFeature.KafkaWire"/> (0) or <see cref="InterBrokerProtocolFeature.Native"/> (1).
    /// A broker that never advertised the feature (an older build) reads as
    /// <see cref="InterBrokerProtocolFeature.KafkaWire"/>. The cluster-wide finalized level is the MIN of
    /// this across all brokers — see <see cref="ClusterState.FinalizedInterBrokerProtocol"/>.
    /// </summary>
    public short InterBrokerProtocol { get; init; } = InterBrokerProtocolFeature.KafkaWire;

    /// <summary>
    /// Endpoint for inter-broker communication.
    /// Defaults to Port + 1000 if not explicitly set.
    /// </summary>
    public int ReplicationPort
    {
        get => _replicationPort ?? Port + 1000;
        init => _replicationPort = value;
    }
    private readonly int? _replicationPort;

    /// <summary>
    /// Whether <see cref="ReplicationPort"/> was explicitly set (discovered/advertised) rather than
    /// derived from the client port. Lets a re-registration merge distinguish a real discovered
    /// port worth preserving from a computed guess that must re-derive from the NEW client port.
    /// </summary>
    public bool HasExplicitReplicationPort => _replicationPort.HasValue;

    /// <summary>
    /// The further client listeners this broker registered with (#273), each with the address its clients are told.
    /// The broker's own listener is <see cref="Host"/> and <see cref="Port"/> and is not in here.
    /// </summary>
    public IReadOnlyList<ListenerSpec> Listeners
    {
        // An entry written before there were any names none.
        get => _listeners ?? [];
        init => _listeners = value;
    }
    private readonly IReadOnlyList<ListenerSpec>? _listeners;

    /// <summary>
    /// The address a client that came in on <paramref name="listener"/> reaches this broker at: that of its listener
    /// of the same name, or <see cref="Host"/> and <see cref="Port"/> for the broker's own listener (<c>null</c>) and
    /// where this broker has no such listener.
    /// </summary>
    public (string Host, int Port) EndpointFor(string? listener)
    {
        if (listener is not null)
        {
            foreach (var known in Listeners)
            {
                if (string.Equals(known.Name, listener, StringComparison.OrdinalIgnoreCase))
                    return (known.Host, known.Port);
            }
        }
        return (Host, Port);
    }

    /// <summary>The host and port for clients.</summary>
    public string Endpoint => $"{Host}:{Port}";

    /// <summary>The host and port for replication.</summary>
    public string ReplicationEndpoint => $"{Host}:{ReplicationPort}";

    /// <inheritdoc/>
    public override string ToString() => $"Broker-{BrokerId}@{Endpoint}";

    // Records use all properties for equality by default.
    // Override to only use BrokerId for dictionary key behavior.
    /// <inheritdoc/>
    public bool Equals(BrokerNode? other) => other is not null && BrokerId == other.BrokerId;

    /// <inheritdoc/>
    public override int GetHashCode() => BrokerId.GetHashCode();
}
