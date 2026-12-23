namespace Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;

/// <summary>
/// Cluster information.
/// </summary>
public record ClusterInfo
{
    /// <summary>The id of the broker that answered.</summary>
    public int BrokerId { get; init; }

    /// <summary>The host of the broker that answered.</summary>
    public string Host { get; init; } = string.Empty;

    /// <summary>The port of the broker that answered.</summary>
    public int Port { get; init; }

    /// <summary>Whether the broker that answered is the controller.</summary>
    public bool IsController { get; init; }

    /// <summary>The id of the controller.</summary>
    public int ControllerId { get; init; }

    /// <summary>The epoch of the controller. It grows with every new controller.</summary>
    public int ControllerEpoch { get; init; }

    /// <summary>Whether the broker that answered leads the Raft quorum.</summary>
    public bool IsRaftLeader { get; init; }

    /// <summary>The current term of the Raft quorum.</summary>
    public int RaftTerm { get; init; }

    /// <summary>The number of topics in the cluster.</summary>
    public int TopicCount { get; init; }

    /// <summary>The number of partitions of all topics together.</summary>
    public int TotalPartitions { get; init; }
}
