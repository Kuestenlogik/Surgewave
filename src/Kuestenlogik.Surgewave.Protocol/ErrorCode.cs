namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Protocol error codes. The numeric values are Kafka-wire compatible (KIP error codes),
/// but this enum is the neutral, shared error vocabulary for the whole system: the native
/// protocol, the client SDK exceptions and the Kafka wire plugin all surface it.
/// </summary>
/// <remarks>
/// #59: physically relocated from the Protocol.Kafka plugin into the neutral Protocol
/// assembly so the client SDK (ConsumeException / ProduceException / RecoverySuggestion)
/// no longer drags Protocol.Kafka into every consumer's binary. The namespace is kept as
/// <c>Kuestenlogik.Surgewave.Protocol.Kafka</c> deliberately, so no call site changes:
/// Protocol.Kafka references Protocol and re-sees the type transparently.
/// </remarks>
public enum ErrorCode : short
{
    /// <summary>No error.</summary>
    None = 0,

    /// <summary>An error the broker has no code for.</summary>
    Unknown = -1,

    /// <summary>The offset lies outside of what the partition holds.</summary>
    OffsetOutOfRange = 1,

    /// <summary>The record batch is damaged: its checksum or its structure is wrong.</summary>
    CorruptMessage = 2,

    /// <summary>This broker does not know the topic or the partition.</summary>
    UnknownTopicOrPartition = 3,

    /// <summary>The requested fetch size is not valid.</summary>
    InvalidFetchSize = 4,

    /// <summary>The partition has no leader at the moment.</summary>
    LeaderNotAvailable = 5,

    /// <summary>This broker is not the leader of the partition.</summary>
    NotLeaderForPartition = 6,

    /// <summary>The request took longer than it was allowed to.</summary>
    RequestTimedOut = 7,

    /// <summary>The broker is not available.</summary>
    BrokerNotAvailable = 8,

    /// <summary>The replica is not available on this broker.</summary>
    ReplicaNotAvailable = 9,

    /// <summary>The record is larger than the topic allows.</summary>
    MessageTooLarge = 10,

    /// <summary>The controller epoch in the request is outdated.</summary>
    StaleControllerEpoch = 11,

    /// <summary>The metadata of a committed offset is too long.</summary>
    OffsetMetadataTooLarge = 12,

    /// <summary>The connection was lost before a response arrived.</summary>
    NetworkException = 13,

    /// <summary>The coordinator is still loading its state.</summary>
    CoordinatorLoadInProgress = 14,

    /// <summary>The coordinator is not available.</summary>
    CoordinatorNotAvailable = 15,

    /// <summary>This broker is not the coordinator of the group or the transaction.</summary>
    NotCoordinator = 16,

    /// <summary>The name of the topic is not valid.</summary>
    InvalidTopicException = 17,

    /// <summary>The record batch is larger than a log segment.</summary>
    RecordListTooLarge = 18,

    /// <summary>Too few replicas are in sync for the write.</summary>
    NotEnoughReplicas = 19,

    /// <summary>The records were written, but then too few replicas were in sync.</summary>
    NotEnoughReplicasAfterAppend = 20,

    /// <summary>The value of <c>acks</c> is not valid.</summary>
    InvalidRequiredAcks = 21,

    /// <summary>The generation of the group in the request is outdated.</summary>
    IllegalGeneration = 22,

    /// <summary>The member's protocols do not fit those of the group.</summary>
    InconsistentGroupProtocol = 23,

    /// <summary>The id of the group is not valid.</summary>
    InvalidGroupId = 24,

    /// <summary>The group does not know the member.</summary>
    UnknownMemberId = 25,

    /// <summary>The session timeout lies outside of what the broker allows.</summary>
    InvalidSessionTimeout = 26,

    /// <summary>The group is rebalancing, and the member has to join again.</summary>
    RebalanceInProgress = 27,

    /// <summary>The offset data of the commit is too large.</summary>
    InvalidCommitOffsetSize = 28,

    /// <summary>The principal may not access the topic.</summary>
    TopicAuthorizationFailed = 29,

    /// <summary>The principal may not access the group.</summary>
    GroupAuthorizationFailed = 30,

    /// <summary>The principal may not perform the operation on the cluster.</summary>
    ClusterAuthorizationFailed = 31,

    /// <summary>The timestamp of the record is outside of what the topic allows.</summary>
    InvalidTimestamp = 32,

    /// <summary>The broker does not offer the SASL mechanism.</summary>
    UnsupportedSaslMechanism = 33,

    /// <summary>The request does not fit the state of the SASL handshake.</summary>
    IllegalSaslState = 34,

    /// <summary>The broker does not support this version of the request.</summary>
    UnsupportedVersion = 35,

    /// <summary>A topic of this name exists.</summary>
    TopicAlreadyExists = 36,

    /// <summary>The number of partitions is not valid.</summary>
    InvalidPartitions = 37,

    /// <summary>The replication factor is not positive or larger than the number of brokers.</summary>
    InvalidReplicationFactor = 38,

    /// <summary>The replica assignment is not valid.</summary>
    InvalidReplicaAssignment = 39,

    /// <summary>A configuration value is not valid.</summary>
    InvalidConfig = 40,

    /// <summary>This broker is not the controller.</summary>
    NotController = 41,

    /// <summary>The request is malformed or contradicts itself.</summary>
    InvalidRequest = 42,

    /// <summary>The message format of the topic does not support the request.</summary>
    UnsupportedForMessageFormat = 43,

    /// <summary>Request parameters do not satisfy the configured policy.</summary>
    PolicyViolation = 44,

    // Transaction and idempotent producer errors
    // 45, not 44: this used to be numbered one too low, which put it on POLICY_VIOLATION's code and
    // left 45 unused. An idempotent producer that broke its sequence was told its request violated
    // a policy — both are fatal to the client, so nothing hung, but the diagnosis was wrong and any
    // client branching on 45 never saw it.
    /// <summary>The sequence number of an idempotent producer has a gap.</summary>
    OutOfOrderSequenceNumber = 45,

    /// <summary>The sequence number of an idempotent producer was seen before.</summary>
    DuplicateSequenceNumber = 46,

    /// <summary>A newer producer with the same transactional id has taken over.</summary>
    InvalidProducerEpoch = 47,

    /// <summary>The transaction is in a state that does not allow the operation.</summary>
    InvalidTxnState = 48,

    /// <summary>The producer id does not belong to the transactional id.</summary>
    InvalidProducerIdMapping = 49,

    /// <summary>The transaction timeout is larger than the broker allows.</summary>
    InvalidTransactionTimeout = 50,

    /// <summary>Another operation of the same transaction is still running.</summary>
    ConcurrentTransactions = 51,

    /// <summary>A newer transaction coordinator has taken over.</summary>
    TransactionCoordinatorFenced = 52,

    /// <summary>The principal may not use the transactional id.</summary>
    TransactionalIdAuthorizationFailed = 53,

    /// <summary>The broker runs without security, so it cannot answer the request.</summary>
    SecurityDisabled = 54,

    /// <summary>The operation was not attempted, because another one in the same request failed.</summary>
    OperationNotAttempted = 55,

    /// <summary>Reading from or writing to the disk failed.</summary>
    KafkaStorageError = 56,

    /// <summary>The log directory is not configured on the broker.</summary>
    LogDirNotFound = 57,

    /// <summary>The SASL authentication failed.</summary>
    SaslAuthenticationFailed = 58,

    /// <summary>The broker has no state for the producer id.</summary>
    UnknownProducerId = 59,

    /// <summary>The partition is being reassigned.</summary>
    ReassignmentInProgress = 60,

    /// <summary>Delegation tokens are not enabled.</summary>
    DelegationTokenAuthDisabled = 61,

    /// <summary>The delegation token does not exist.</summary>
    DelegationTokenNotFound = 62,

    /// <summary>The delegation token belongs to another principal.</summary>
    DelegationTokenOwnerMismatch = 63,

    /// <summary>A delegation token cannot be requested over this connection.</summary>
    DelegationTokenRequestNotAllowed = 64,

    /// <summary>The principal may not access the delegation token.</summary>
    DelegationTokenAuthorizationFailed = 65,

    /// <summary>The delegation token has expired.</summary>
    DelegationTokenExpired = 66,

    /// <summary>The type of the principal is not supported.</summary>
    InvalidPrincipalType = 67,

    // Consumer group errors (continued)
    /// <summary>The group still has members.</summary>
    NonEmptyGroup = 68,

    /// <summary>The group does not exist.</summary>
    GroupIdNotFound = 69,

    /// <summary>The client's version of the request cannot carry the compression of the records.</summary>
    UnsupportedCompressionType = 76,

    /// <summary>The epoch of the broker in the request is outdated.</summary>
    StaleBrokerEpoch = 77,

    // Reassignment / leader-election errors (KIP-455 / KIP-460)
    /// <summary>The leader cannot tell the end of its log for consumers yet; try again.</summary>
    OffsetNotAvailable = 78,

    /// <summary>The preferred leader is not available.</summary>
    PreferredLeaderNotAvailable = 80,

    /// <summary>No replica is eligible as the leader.</summary>
    EligibleLeadersNotAvailable = 83,

    /// <summary>The partition is led by the right replica already.</summary>
    ElectionNotNeeded = 84,

    /// <summary>The partition is not being reassigned.</summary>
    NoReassignmentInProgress = 85,

    /// <summary>A group is subscribed to the topic, so its offsets cannot be deleted.</summary>
    GroupSubscribedToTopic = 86,

    /// <summary>
    /// The record failed broker-side validation and was rejected. Kafka's INVALID_RECORD.
    /// </summary>
    /// <remarks>
    /// Distinct from <see cref="CorruptMessage"/>, which means the bytes did not survive transport:
    /// this one means well-formed bytes the broker will not accept. Kafka uses it for, among other
    /// things, a produce request carrying more than one record batch per partition
    /// (ProduceRequest.validateRecords: "only allowed to contain exactly one record batch per
    /// partition").
    /// </remarks>
    InvalidRecord = 87,

    /// <summary>A transaction has offsets of the group that are not decided yet, and the client asked for stable ones.</summary>
    UnstableOffsetCommit = 88,

    // KRaft errors
    /// <summary>The snapshot does not exist.</summary>
    SnapshotNotFound = 98,

    // KIP-554 SCRAM credential management
    /// <summary>The resource does not exist.</summary>
    ResourceNotFound = 91,

    /// <summary>The request names the same resource twice.</summary>
    DuplicateResource = 92,

    /// <summary>The credential does not meet the requirements of its mechanism.</summary>
    UnacceptableCredential = 93,

    // Topic ID errors (KIP-516)
    /// <summary>The broker does not know the topic id.</summary>
    UnknownTopicId = 100,

    // Cluster ID errors
    /// <summary>The cluster id in the request is not that of the cluster.</summary>
    InconsistentClusterId = 104,

    // KIP-848 next-gen consumer protocol
    /// <summary>The member epoch is fenced by the group coordinator. The member must abandon all its partitions and rejoin.</summary>
    FencedMemberEpoch = 110,

    /// <summary>The instance ID is still used by another member in the consumer group. That member must leave first.</summary>
    UnreleasedInstanceId = 111,

    /// <summary>
    /// The producer has been fenced: a newer producer with the same transactional id exists, or the
    /// coordinator aborted the transaction and bumped the epoch. Recoverable by re-initialising.
    /// </summary>
    ProducerFenced = 90,

    /// <summary>The assignor or its version range is not supported by the consumer group.</summary>
    UnsupportedAssignor = 112,

    /// <summary>The member epoch is stale. The member must retry after receiving its updated member epoch via the ConsumerGroupHeartbeat API.</summary>
    StaleMemberEpoch = 113,

    /// <summary>A PushTelemetry payload is larger than the broker's telemetry max bytes (KIP-714, KAFKA-21076).</summary>
    TelemetryTooLarge = 118,

    /// <summary>
    /// Client metadata is stale; the client should rebootstrap to obtain new metadata (KIP-1242).
    /// Surfaced from ApiVersions v5+ when the client's supplied ClusterId / NodeId hint disagrees
    /// with the broker's own identity — typically after an IP-reuse where the client cached the
    /// wrong broker's bootstrap address.
    /// </summary>
    RebootstrapRequired = 129,

    /// <summary>The node to add to the voters of the metadata log votes already (KIP-853).</summary>
    DuplicateVoter = 126,

    /// <summary>The node to remove from the voters of the metadata log, or to update, does not vote (KIP-853).</summary>
    VoterNotFound = 127,

    /// <summary>The transaction cannot continue and the client must abort it, e.g. a partition that was not added to it.</summary>
    TransactionAbortable = 120,

    /// <summary>A share-group acknowledgement names a record the member does not hold (KIP-932, #228).</summary>
    InvalidRecordState = 121,

    /// <summary>The share session a ShareFetch or ShareAcknowledge continues is not known to the broker (KIP-932, #228).</summary>
    ShareSessionNotFound = 122,

    /// <summary>The share session epoch is not the one the broker expects next (KIP-932, #228).</summary>
    InvalidShareSessionEpoch = 123,

    /// <summary>Another member has taken the static member's instance id over (KIP-345).</summary>
    FencedInstanceId = 82,

    /// <summary>The topology of a streams group cannot be run (KIP-1071).</summary>
    StreamsInvalidTopology = 130,

    /// <summary>The epoch of the topology does not fit the group's topology (KIP-1071).</summary>
    StreamsInvalidTopologyEpoch = 131,

    /// <summary>The topology is older than the group's (KIP-1071).</summary>
    StreamsTopologyFenced = 132,

    /// <summary>The description of a topology was not taken (KIP-1331).</summary>
    StreamsTopologyDescriptionUpdateFailed = 135,
}
