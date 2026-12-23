using Kuestenlogik.Surgewave.Protocol;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Kafka API keys for different request types
/// </summary>
public enum ApiKey : short
{
    /// <summary>Writes records to partitions.</summary>
    Produce = 0,

    /// <summary>Reads records from partitions.</summary>
    Fetch = 1,

    /// <summary>Finds offsets by timestamp, or the first and last of a partition.</summary>
    ListOffsets = 2,

    /// <summary>Describes brokers, topics and partitions.</summary>
    Metadata = 3,

    /// <summary>Tells a broker which partitions it leads or follows.</summary>
    LeaderAndIsr = 4,

    /// <summary>Tells a broker to give up replicas.</summary>
    StopReplica = 5,

    /// <summary>Sends the state of the cluster to a broker.</summary>
    UpdateMetadata = 6,

    /// <summary>Hands over the leadership of a broker that is about to stop.</summary>
    ControlledShutdown = 7,

    /// <summary>Commits the offsets of a consumer group.</summary>
    OffsetCommit = 8,

    /// <summary>Reads the committed offsets of a consumer group.</summary>
    OffsetFetch = 9,

    /// <summary>Finds the coordinator of a group or a transaction.</summary>
    FindCoordinator = 10,

    /// <summary>Lets a member join a consumer group.</summary>
    JoinGroup = 11,

    /// <summary>Keeps a member in its consumer group.</summary>
    Heartbeat = 12,

    /// <summary>Takes members out of a consumer group.</summary>
    LeaveGroup = 13,

    /// <summary>Hands out the assignments of a consumer group.</summary>
    SyncGroup = 14,

    /// <summary>Describes consumer groups.</summary>
    DescribeGroups = 15,

    /// <summary>Lists the groups of a broker.</summary>
    ListGroups = 16,

    /// <summary>Chooses a SASL mechanism.</summary>
    SaslHandshake = 17,

    /// <summary>Lists the requests a broker supports, with their versions.</summary>
    ApiVersions = 18,

    /// <summary>Creates topics.</summary>
    CreateTopics = 19,

    /// <summary>Deletes topics.</summary>
    DeleteTopics = 20,

    /// <summary>Deletes the records before an offset.</summary>
    DeleteRecords = 21,

    /// <summary>Gives a producer its id and epoch.</summary>
    InitProducerId = 22,

    /// <summary>Finds where a leader epoch ends.</summary>
    OffsetForLeaderEpoch = 23,

    /// <summary>Adds partitions to a transaction.</summary>
    AddPartitionsToTxn = 24,

    /// <summary>Adds the offsets of a group to a transaction.</summary>
    AddOffsetsToTxn = 25,

    /// <summary>Commits or aborts a transaction.</summary>
    EndTxn = 26,

    /// <summary>Writes the end of a transaction into its partitions.</summary>
    WriteTxnMarkers = 27,

    /// <summary>Commits offsets as part of a transaction.</summary>
    TxnOffsetCommit = 28,

    /// <summary>Lists access control entries.</summary>
    DescribeAcls = 29,

    /// <summary>Creates access control entries.</summary>
    CreateAcls = 30,

    /// <summary>Deletes access control entries.</summary>
    DeleteAcls = 31,

    /// <summary>Reads configurations.</summary>
    DescribeConfigs = 32,

    /// <summary>Replaces configurations.</summary>
    AlterConfigs = 33,

    /// <summary>Moves replicas to other log directories.</summary>
    AlterReplicaLogDirs = 34,

    /// <summary>Describes the log directories of a broker.</summary>
    DescribeLogDirs = 35,

    /// <summary>Carries one step of a SASL authentication.</summary>
    SaslAuthenticate = 36,

    /// <summary>Raises the partition count of topics.</summary>
    CreatePartitions = 37,

    /// <summary>Creates a delegation token.</summary>
    CreateDelegationToken = 38,

    /// <summary>Renews a delegation token.</summary>
    RenewDelegationToken = 39,

    /// <summary>Lets a delegation token expire.</summary>
    ExpireDelegationToken = 40,

    /// <summary>Lists delegation tokens.</summary>
    DescribeDelegationToken = 41,

    /// <summary>Deletes groups.</summary>
    DeleteGroups = 42,

    /// <summary>Elects leaders of partitions.</summary>
    ElectLeaders = 43,

    /// <summary>Changes single values of configurations.</summary>
    IncrementalAlterConfigs = 44,

    /// <summary>Begins or cancels reassignments of partitions.</summary>
    AlterPartitionReassignments = 45,

    /// <summary>Lists the reassignments under way.</summary>
    ListPartitionReassignments = 46,

    /// <summary>Deletes committed offsets.</summary>
    OffsetDelete = 47,

    /// <summary>Lists client quotas.</summary>
    DescribeClientQuotas = 48,

    /// <summary>Changes client quotas.</summary>
    AlterClientQuotas = 49,

    /// <summary>Lists the SCRAM credentials of users.</summary>
    DescribeUserScramCredentials = 50,

    /// <summary>Changes the SCRAM credentials of users.</summary>
    AlterUserScramCredentials = 51,

    /// <summary>Asks for a vote in the election of the metadata quorum.</summary>
    Vote = 52,

    /// <summary>Announces the new leader of the metadata quorum.</summary>
    BeginQuorumEpoch = 53,

    /// <summary>Announces that the leader of the metadata quorum steps down.</summary>
    EndQuorumEpoch = 54,

    /// <summary>Describes the metadata quorum.</summary>
    DescribeQuorum = 55,

    /// <summary>Reports a change of the in-sync replicas to the controller.</summary>
    AlterPartition = 56,

    /// <summary>Changes the finalized feature levels of the cluster.</summary>
    UpdateFeatures = 57,

    /// <summary>Forwards the request of a client to the controller.</summary>
    Envelope = 58,

    /// <summary>Fetches a snapshot of the metadata.</summary>
    FetchSnapshot = 59,

    /// <summary>Describes the cluster.</summary>
    DescribeCluster = 60,

    /// <summary>Lists the producers that have written to partitions.</summary>
    DescribeProducers = 61,

    /// <summary>Registers a broker with the controller.</summary>
    BrokerRegistration = 62,

    /// <summary>Keeps the registration of a broker alive.</summary>
    BrokerHeartbeat = 63,

    /// <summary>Removes the registration of a broker.</summary>
    UnregisterBroker = 64,

    /// <summary>Describes transactions.</summary>
    DescribeTransactions = 65,

    /// <summary>Lists transactions.</summary>
    ListTransactions = 66,

    /// <summary>Gives a broker a range of producer ids.</summary>
    AllocateProducerIds = 67,

    /// <summary>Keeps a member in a group of the newer consumer protocol (KIP-848).</summary>
    ConsumerGroupHeartbeat = 68,

    /// <summary>Describes groups of the newer consumer protocol (KIP-848).</summary>
    ConsumerGroupDescribe = 69,

    /// <summary>Registers a controller.</summary>
    ControllerRegistration = 70,

    /// <summary>Tells a client which metrics it should send.</summary>
    GetTelemetrySubscriptions = 71,

    /// <summary>Sends the metrics of a client.</summary>
    PushTelemetry = 72,

    /// <summary>Tells the controller in which log directory a replica lies.</summary>
    AssignReplicasToDirs = 73,

    /// <summary>Lists the resources that have a configuration.</summary>
    ListConfigResources = 74,

    /// <summary>Describes the partitions of topics, page by page.</summary>
    DescribeTopicPartitions = 75,

    // Kafka 4.2: Share Groups (KIP-932)
    /// <summary>Keeps a member in a share group.</summary>
    ShareGroupHeartbeat = 76,

    /// <summary>Describes share groups.</summary>
    ShareGroupDescribe = 77,

    /// <summary>Fetches records for a member of a share group.</summary>
    ShareFetch = 78,

    /// <summary>Acknowledges records for a member of a share group.</summary>
    ShareAcknowledge = 79,

    // Kafka 4.1: Dynamic Raft Voters (KIP-853)
    /// <summary>Adds a voter to the metadata quorum.</summary>
    AddRaftVoter = 80,

    /// <summary>Removes a voter from the metadata quorum.</summary>
    RemoveRaftVoter = 81,

    /// <summary>Changes the endpoints of a voter of the metadata quorum.</summary>
    UpdateRaftVoter = 82,

    // Kafka 4.2: Share Group State (KIP-932 internal)
    /// <summary>Sets up the stored state of a share group.</summary>
    InitializeShareGroupState = 83,

    /// <summary>Reads the stored state of a share group.</summary>
    ReadShareGroupState = 84,

    /// <summary>Writes the stored state of a share group.</summary>
    WriteShareGroupState = 85,

    /// <summary>Deletes the stored state of a share group.</summary>
    DeleteShareGroupState = 86,

    /// <summary>Reads where a share group stands, without its records.</summary>
    ReadShareGroupStateSummary = 87,

    // Kafka 4.2: Streams Group Protocol (KIP-1071)
    /// <summary>Keeps a member in a streams group.</summary>
    StreamsGroupHeartbeat = 88,

    /// <summary>Describes streams groups.</summary>
    StreamsGroupDescribe = 89,

    // Kafka 4.2: Share Group Offset Management (KIP-932)
    /// <summary>Reads the start offsets of share groups.</summary>
    DescribeShareGroupOffsets = 90,

    /// <summary>Sets the start offsets of a share group.</summary>
    AlterShareGroupOffsets = 91,

    /// <summary>Deletes the start offsets of a share group.</summary>
    DeleteShareGroupOffsets = 92,

    // KIP-1331: the description of a streams topology
    /// <summary>Stores the description of a streams group's topology.</summary>
    StreamsGroupTopologyDescriptionUpdate = 93
}


/// <summary>
/// Base class for all Kafka protocol requests
/// </summary>
public abstract class KafkaRequest : IProtocolRequest
{
    /// <summary>The kind of request.</summary>
    public required ApiKey ApiKey { get; init; }

    /// <summary>The version of the request.</summary>
    public required short ApiVersion { get; init; }

    /// <inheritdoc/>
    public required int CorrelationId { get; init; }

    /// <inheritdoc/>
    public required string ClientId { get; init; }

    /// <summary>
    /// The client instance id from request header v3 (KIP-1313, tagged field 0), or null when the header does not
    /// carry it — the same id a client reports its telemetry under.
    /// </summary>
    public Guid? HeaderClientInstanceId { get; set; }

    /// <summary>Writes the body of the request in its version.</summary>
    public abstract void WriteTo(KafkaProtocolWriter writer);

    /// <summary>
    /// Writes the request header in the version the API and its version call for: v1, or v2 with tagged fields where
    /// the request is flexible (v3's tagged field where the header has a client instance id). Every request's
    /// <see cref="WriteTo"/> begins with it.
    /// </summary>
    /// <remarks>
    /// The client id is an int16-length string in every header version (RequestHeader.json, "flexibleVersions": "none"),
    /// also ahead of a flexible body. Each request wrote its own header, 61 of them with a compact client id, which no
    /// broker can parse (#248).
    /// </remarks>
    protected void WriteHeader(KafkaProtocolWriter writer)
    {
        ArgumentNullException.ThrowIfNull(writer);

        writer.WriteInt16((short)ApiKey);
        writer.WriteInt16(ApiVersion);
        writer.WriteInt32(CorrelationId);
        writer.WriteString(ClientId);

        // An ApiVersions request has the flexible header from version 3 on; only its response keeps the classic one.
        var flexible = ApiKey == ApiKey.ApiVersions ? ApiVersion >= 3 : ProtocolVersions.IsFlexible(ApiKey, ApiVersion);
        if (!flexible)
            return;

        if (HeaderClientInstanceId is not { } instance)
        {
            writer.WriteVarInt(0);
            return;
        }

        writer.WriteVarInt(1);
        writer.WriteVarInt(0); // tag 0: ClientInstanceId
        writer.WriteVarInt(16);
        writer.WriteUuid(instance);
    }

    /// <summary>
    /// Serialize the request to binary format
    /// </summary>
    public byte[] Serialize()
    {
        using var writer = new KafkaProtocolWriter();
        WriteTo(writer);
        return writer.ToArray();
    }
}

/// <summary>
/// Base class for all Kafka protocol responses.
///
/// <para>A response may carry <b>borrowed</b> memory — the fetch path serves record sets straight
/// out of a pooled or memory-mapped storage lease instead of copying them (#78). Such a response
/// owns that lease until it has been serialized: <b>whoever received a response calls
/// <see cref="ReleaseBorrowedMemory"/> once it has been written</b> — for the broker that is the
/// connection loop in <c>KafkaConnectionHandler</c>. Responses that borrow nothing (the vast
/// majority) release to a no-op, so the rule is uniform and costs nothing.</para>
///
/// <para><b>Do not read a response's payload after releasing it.</b> A returned pool buffer can be
/// handed to an unrelated partition, and a released memory-mapped view is no longer mapped at all
/// — reading through it takes the process down. Consumers that need the bytes to outlive the
/// response must copy them.</para>
///
/// <para>Deliberately <b>not</b> <see cref="IDisposable"/>: a response does not own a resource in
/// the usual sense, and declaring it disposable would make every one of the dozens of response
/// constructions across the handlers an ownership question (CA2000) for a rule that concerns
/// exactly one API.</para>
/// </summary>
public abstract class KafkaResponse : IProtocolResponse
{
    // Most responses attach nothing and single-partition fetches attach exactly one lease, so the
    // first one lives in a field and only multi-partition fetches pay for a list.
    private IDisposable? _lifetime;
    private List<IDisposable>? _additionalLifetimes;

    /// <inheritdoc/>
    public required int CorrelationId { get; init; }

    /// <summary>The version of the request that is answered.</summary>
    public required short ApiVersion { get; init; }

    /// <summary>
    /// Ties <paramref name="lifetime"/> to this response: it is released by
    /// <see cref="ReleaseBorrowedMemory"/>, i.e. once the response has been written to the wire
    /// (#78). Used by the fetch path to hand a storage lease across the stack instead of
    /// materializing its bytes into an array.
    /// </summary>
    public void AttachLifetime(IDisposable lifetime)
    {
        if (_lifetime is null)
        {
            _lifetime = lifetime;
            return;
        }

        (_additionalLifetimes ??= []).Add(lifetime);
    }

    /// <summary>
    /// Releases every attached lease, giving pooled buffers and mapped views back. Idempotent; the
    /// payload memory of a borrowed record set is invalid afterwards.
    /// </summary>
    public void ReleaseBorrowedMemory()
    {
        var first = _lifetime;
        var additional = _additionalLifetimes;
        _lifetime = null;
        _additionalLifetimes = null;

        first?.Dispose();

        if (additional is null)
            return;

        foreach (var lifetime in additional)
            lifetime.Dispose();
    }

    /// <summary>Writes the body of the response in its version.</summary>
    public abstract void WriteTo(KafkaProtocolWriter writer);

    /// <summary>
    /// Serialize the response to binary format
    /// </summary>
    public byte[] Serialize()
    {
        using var writer = new KafkaProtocolWriter();
        WriteTo(writer);
        return writer.ToArray();
    }
}
