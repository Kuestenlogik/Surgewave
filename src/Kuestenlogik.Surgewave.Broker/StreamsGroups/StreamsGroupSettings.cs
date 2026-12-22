namespace Kuestenlogik.Surgewave.Broker.StreamsGroups;

/// <summary>What streams groups run with (KIP-1071), from the broker's configuration.</summary>
public sealed record StreamsGroupSettings
{
    /// <summary>How long a member may stay silent; <c>group.streams.session.timeout.ms</c>.</summary>
    public TimeSpan SessionTimeout { get; init; } = TimeSpan.FromSeconds(45);

    /// <summary>How often a member is to send a heartbeat; <c>group.streams.heartbeat.interval.ms</c>.</summary>
    public int HeartbeatIntervalMs { get; init; } = 5000;

    /// <summary>How many copies of a task's state are kept on other instances; <c>group.streams.num.standby.replicas</c>.</summary>
    public int StandbyReplicas { get; init; }

    /// <summary>
    /// The client tags whose values standby tasks are spread over; <c>group.streams.rack.aware.assignment.tags</c>.
    /// </summary>
    public IReadOnlyList<string> RackAwareAssignmentTags { get; init; } = [];

    /// <summary>The replication factor of an internal topic whose application asks for the broker's default.</summary>
    public short DefaultReplicationFactor { get; init; } = 1;

    /// <summary>The settings of the broker's configuration.</summary>
    public static StreamsGroupSettings From(BrokerConfig config) => new()
    {
        SessionTimeout = TimeSpan.FromMilliseconds(config.StreamsGroupSessionTimeoutMs),
        HeartbeatIntervalMs = config.StreamsGroupHeartbeatIntervalMs,
        StandbyReplicas = config.StreamsGroupNumStandbyReplicas,
        RackAwareAssignmentTags = config.StreamsGroupRackAwareAssignmentTags,
        DefaultReplicationFactor = config.DefaultReplicationFactor,
    };
}
