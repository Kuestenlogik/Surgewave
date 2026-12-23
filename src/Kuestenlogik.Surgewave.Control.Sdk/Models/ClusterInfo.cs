namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>A cluster.</summary>
public record ClusterInfo(
    string ClusterId,
    int ControllerId,
    int BrokerCount,
    int TopicCount,
    int PartitionCount);

/// <summary>A broker of the cluster.</summary>
public record BrokerInfo(
    int BrokerId,
    string Host,
    int Port,
    string? Rack,
    bool IsController,
    string PeerTransport = "tcp");

/// <summary>A topic without its partitions.</summary>
public record TopicInfo(
    string Name,
    int PartitionCount,
    int ReplicationFactor,
    bool IsInternal);

/// <summary>A topic with its partitions and settings.</summary>
public record TopicDescription(
    string Name,
    int PartitionCount,
    int ReplicationFactor,
    bool IsInternal,
    IReadOnlyList<PartitionInfo> Partitions,
    IReadOnlyDictionary<string, string> Configs);

/// <summary>A partition and where its copies are.</summary>
public record PartitionInfo(
    int PartitionId,
    int Leader,
    IReadOnlyList<int> Replicas,
    IReadOnlyList<int> Isr,
    long HighWatermark,
    long LogStartOffset);

/// <summary>A consumer group without its members.</summary>
public record ConsumerGroupInfo(
    string GroupId,
    string State,
    string ProtocolType,
    int MemberCount);

/// <summary>A consumer group with its members.</summary>
public record ConsumerGroupDescription(
    string GroupId,
    string State,
    string ProtocolType,
    string Protocol,
    int CoordinatorId,
    IReadOnlyList<MemberInfo> Members);

/// <summary>A member of a consumer group.</summary>
public record MemberInfo(
    string MemberId,
    string ClientId,
    string ClientHost,
    IReadOnlyList<TopicPartitionAssignment> Assignments);

/// <summary>The partitions of a topic a member reads.</summary>
public record TopicPartitionAssignment(
    string Topic,
    IReadOnlyList<int> Partitions);

/// <summary>A topic to create.</summary>
public record CreateTopicRequest(
    string Name,
    int NumPartitions,
    short ReplicationFactor,
    IDictionary<string, string>? Configs = null);

/// <summary>How a broker is doing.</summary>
public record HealthDetails
{
    /// <summary>Health of the broker in one word.</summary>
    public string Status { get; init; } = "Unknown";

    /// <summary>When the broker answered.</summary>
    public DateTime Timestamp { get; init; }

    /// <summary>Broker that answered.</summary>
    public int BrokerId { get; init; }

    /// <summary>Host clients reach the broker at.</summary>
    public string Host { get; init; } = "";

    /// <summary>Port clients reach the broker at.</summary>
    public int Port { get; init; }

    /// <summary>Port for gRPC.</summary>
    public int GrpcPort { get; init; }

    /// <summary>How many topics the broker knows.</summary>
    public int TopicsCount { get; init; }

    /// <summary>How many brokers the cluster has.</summary>
    public int BrokersCount { get; init; }

    /// <summary>Broker that is the controller.</summary>
    public int ControllerId { get; init; }

    /// <summary>State of the broker's Raft node; null without Raft.</summary>
    public string? RaftState { get; init; }

    /// <summary>Broker that leads the metadata log; null when none does.</summary>
    public int? RaftLeaderId { get; init; }

    /// <summary>How the parts of the broker are doing.</summary>
    public HealthChecks? Checks { get; init; }
}

/// <summary>How the parts of a broker are doing.</summary>
public record HealthChecks
{
    /// <summary>Health of the broker itself.</summary>
    public string Broker { get; init; } = "Unknown";

    /// <summary>Health of the gRPC endpoint.</summary>
    public string Grpc { get; init; } = "Unknown";

    /// <summary>Health of the storage.</summary>
    public string Storage { get; init; } = "Unknown";
}
