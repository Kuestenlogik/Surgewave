namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Operation codes for Surgewave native protocol
/// </summary>
public enum SurgewaveOpCode : ushort
{
    /// <summary>No operation (default value)</summary>
    None = 0x0000,

    // Connection & Metadata (0x00xx)
    /// <summary>Opens a connection and agrees on what both sides support.</summary>
    Handshake = 0x0001,

    /// <summary>Checks that the connection is alive.</summary>
    Ping = 0x0002,

    /// <summary>Answers <see cref="Ping"/>.</summary>
    Pong = 0x0003,

    /// <summary>Asks for topics and who leads their partitions.</summary>
    GetMetadata = 0x0004,

    /// <summary>Signs the client in with SASL, one message of the mechanism at a time.</summary>
    Authenticate = 0x0005,

    // Produce operations (0x01xx)
    /// <summary>Writes records to a partition.</summary>
    Produce = 0x0100,

    /// <summary>Writes records to several partitions.</summary>
    ProduceBatch = 0x0101,

    /// <summary>Answers <see cref="Produce"/>.</summary>
    ProduceAck = 0x0102,

    /// <summary>
    /// A produce in a producer's transaction (#44): the transactional id, producer id and epoch, then the payload of
    /// <see cref="Produce"/>. An opcode of its own, so that a broker that does not know it refuses the records
    /// instead of appending them outside the transaction.
    /// </summary>
    ProduceTransactional = 0x0103,

    // Consume operations (0x02xx)
    /// <summary>Reads records from a partition.</summary>
    Fetch = 0x0200,

    /// <summary>Answers <see cref="Fetch"/>.</summary>
    FetchResponse = 0x0201,

    /// <summary>Has records sent as they come in.</summary>
    Subscribe = 0x0202,

    /// <summary>Ends a subscription.</summary>
    Unsubscribe = 0x0203,

    // Nack / DLQ operations (0x02xx continued)
    /// <summary>Says that a record could not be processed.</summary>
    Nack = 0x0204,

    /// <summary>Answers <see cref="Nack"/>.</summary>
    NackAck = 0x0205,

    /// <summary>Says how far a subscriber has got, so that more may be sent.</summary>
    StreamAck = 0x0206,

    // Offset management (0x03xx)
    /// <summary>Commits the offset a group goes on from.</summary>
    CommitOffset = 0x0300,

    /// <summary>Asks for the offset a group goes on from.</summary>
    FetchOffset = 0x0301,

    /// <summary>Asks for the first or last offset, or that of a time.</summary>
    ListOffsets = 0x0302,

    // Consumer groups (0x04xx)
    /// <summary>Joins a group.</summary>
    JoinGroup = 0x0400,

    /// <summary>Hands out the partitions of a group.</summary>
    SyncGroup = 0x0401,

    /// <summary>Leaves a group.</summary>
    LeaveGroup = 0x0402,

    /// <summary>Tells the coordinator that a member is alive.</summary>
    Heartbeat = 0x0403,

    /// <summary>Lists the groups.</summary>
    ListGroups = 0x0404,

    /// <summary>Describes a group with its members.</summary>
    DescribeGroup = 0x0405,

    /// <summary>Deletes a group.</summary>
    DeleteGroup = 0x0406,

    /// <summary>Asks which broker coordinates a group or transactional id.</summary>
    FindCoordinator = 0x0407,

    /// <summary>Asks how far a group is behind.</summary>
    GetGroupLag = 0x0408,

    /// <summary>Asks how far all groups are behind.</summary>
    GetLagSummary = 0x0409,

    // Admin operations (0x05xx)
    /// <summary>Creates a topic.</summary>
    CreateTopic = 0x0500,

    /// <summary>Deletes a topic.</summary>
    DeleteTopic = 0x0501,

    /// <summary>Lists the topics.</summary>
    ListTopics = 0x0502,

    /// <summary>Describes a topic with its partitions.</summary>
    DescribeTopic = 0x0503,

    /// <summary>Changes the settings of a topic.</summary>
    AlterConfig = 0x0504,

    /// <summary>Asks for the settings of a topic.</summary>
    DescribeConfig = 0x0505,

    /// <summary>Describes the cluster.</summary>
    GetClusterInfo = 0x0506,

    /// <summary>Lists the brokers.</summary>
    ListBrokers = 0x0507,

    /// <summary>Moves partitions to other brokers.</summary>
    AlterPartitionReassignments = 0x0508,

    /// <summary>Asks how far moving partitions is.</summary>
    ListPartitionReassignments = 0x0509,

    /// <summary>Compacts logs now.</summary>
    TriggerLogCompaction = 0x050A,

    /// <summary>Asks how large logs are and how they are cleaned up.</summary>
    GetCompactionStatus = 0x050B,

    /// <summary>Checks the checksums of logs.</summary>
    VerifyLogIntegrity = 0x050C,

    /// <summary>Gives a topic more partitions.</summary>
    CreatePartitions = 0x050D,

    /// <summary>Deletes the records before an offset.</summary>
    DeleteRecords = 0x050E,

    // Transaction operations (0x06xx)
    /// <summary>Gives a producer its id and epoch.</summary>
    InitProducerId = 0x0600,

    /// <summary>Adds partitions to a transaction.</summary>
    AddPartitionsToTxn = 0x0601,

    /// <summary>Adds a group's offsets to a transaction.</summary>
    AddOffsetsToTxn = 0x0602,

    /// <summary>Commits a group's offsets in a transaction.</summary>
    TxnOffsetCommit = 0x0603,

    /// <summary>Commits or aborts a transaction.</summary>
    EndTxn = 0x0604,

    /// <summary>Lists the transactions.</summary>
    ListTransactions = 0x0605,

    /// <summary>Describes transactions.</summary>
    DescribeTransactions = 0x0606,

    // Quota operations (0x07xx)
    /// <summary>Asks for the default quotas.</summary>
    GetQuotaConfig = 0x0700,

    /// <summary>Changes the default quotas.</summary>
    SetQuotaConfig = 0x0701,

    /// <summary>Asks for the quotas of a client.</summary>
    DescribeClientQuotas = 0x0702,

    /// <summary>Lists the clients with quotas.</summary>
    ListClientQuotas = 0x0703,

    // Security operations (0x08xx)
    /// <summary>Asks for entries of the access control lists.</summary>
    DescribeAcls = 0x0800,

    /// <summary>Adds entries to the access control lists.</summary>
    CreateAcls = 0x0801,

    /// <summary>Deletes entries from the access control lists.</summary>
    DeleteAcls = 0x0802,

    // Leader operations (0x09xx)
    /// <summary>Elects the leader of a partition.</summary>
    ElectLeader = 0x0900,

    /// <summary>Asks for the settings of a broker.</summary>
    DescribeBrokerConfig = 0x0901,

    /// <summary>Changes the settings of a broker.</summary>
    AlterBrokerConfig = 0x0902,

    // Schema Registry operations (0x0Axx)
    /// <summary>Lists the subjects.</summary>
    ListSubjects = 0x0A00,

    /// <summary>Lists the versions of a subject.</summary>
    GetSubjectVersions = 0x0A01,

    /// <summary>Registers a schema.</summary>
    RegisterSchema = 0x0A02,

    /// <summary>Asks for a schema by its id.</summary>
    GetSchemaById = 0x0A03,

    /// <summary>Asks for a schema by its subject and version.</summary>
    GetSchemaByVersion = 0x0A04,

    /// <summary>Deletes a subject.</summary>
    DeleteSubject = 0x0A05,

    /// <summary>Deletes a version of a subject.</summary>
    DeleteSchemaVersion = 0x0A06,

    /// <summary>Asks whether a schema could be registered.</summary>
    CheckCompatibility = 0x0A07,

    /// <summary>Asks what new versions must stay compatible with.</summary>
    GetCompatibilityConfig = 0x0A08,

    /// <summary>Changes what new versions must stay compatible with.</summary>
    SetCompatibilityConfig = 0x0A09,

    /// <summary>Lists the kinds of schemas.</summary>
    GetSchemaTypes = 0x0A0A,

    // Connect operations (0x0Bxx)
    /// <summary>Lists the connectors.</summary>
    ListConnectors = 0x0B00,

    /// <summary>Describes a connector.</summary>
    GetConnector = 0x0B01,

    /// <summary>Creates a connector.</summary>
    CreateConnector = 0x0B02,

    /// <summary>Deletes a connector.</summary>
    DeleteConnector = 0x0B03,

    /// <summary>Asks for the configuration of a connector.</summary>
    GetConnectorConfig = 0x0B04,

    /// <summary>Changes the configuration of a connector.</summary>
    UpdateConnectorConfig = 0x0B05,

    /// <summary>Asks how a connector and its tasks are doing.</summary>
    GetConnectorStatus = 0x0B06,

    /// <summary>Restarts a connector.</summary>
    RestartConnector = 0x0B07,

    /// <summary>Pauses a connector.</summary>
    PauseConnector = 0x0B08,

    /// <summary>Lets a paused connector go on.</summary>
    ResumeConnector = 0x0B09,

    /// <summary>Lists the tasks of a connector.</summary>
    GetConnectorTasks = 0x0B0A,

    /// <summary>Restarts a task of a connector.</summary>
    RestartConnectorTask = 0x0B0B,

    /// <summary>Lists the kinds of connectors.</summary>
    ListConnectorPlugins = 0x0B0C,

    // Delegation Token operations (0x0Cxx)
    /// <summary>Creates a delegation token.</summary>
    CreateDelegationToken = 0x0C00,

    /// <summary>Makes a delegation token last longer.</summary>
    RenewDelegationToken = 0x0C01,

    /// <summary>Ends a delegation token.</summary>
    ExpireDelegationToken = 0x0C02,

    /// <summary>Asks for delegation tokens.</summary>
    DescribeDelegationTokens = 0x0C03,

    // Plugin/Marketplace operations (0x0Dxx)
    /// <summary>Looks for plugins in the repositories.</summary>
    SearchPlugins = 0x0D00,

    /// <summary>Describes a plugin.</summary>
    GetPlugin = 0x0D01,

    /// <summary>Installs a plugin.</summary>
    InstallPlugin = 0x0D02,

    /// <summary>Removes a plugin.</summary>
    UninstallPlugin = 0x0D03,

    /// <summary>Lists the installed plugins.</summary>
    ListInstalledPlugins = 0x0D04,

    /// <summary>Asks what a plugin needs.</summary>
    GetPluginDependencies = 0x0D05,

    /// <summary>Sends a plugin package to the broker.</summary>
    UploadPlugin = 0x0D06,

    /// <summary>Tells other brokers that a plugin was installed.</summary>
    PushPluginNotification = 0x0D07,

    /// <summary>Fetches a plugin package from another broker.</summary>
    PullPlugin = 0x0D08,

    // Share Groups (0x0Fxx) — per-message ack/nack, consumer scales beyond partition count
    /// <summary>Joins, stays in or leaves a share group.</summary>
    ShareGroupHeartbeat = 0x0F00,

    /// <summary>Describes share groups.</summary>
    ShareGroupDescribe = 0x0F01,

    /// <summary>Reads records as a member of a share group.</summary>
    ShareFetch = 0x0F02,

    /// <summary>Says what became of records a member of a share group had.</summary>
    ShareAcknowledge = 0x0F03,

    /// <summary>Joins a share group.</summary>
    ShareGroupJoin = 0x0F04,

    /// <summary>Leaves a share group.</summary>
    ShareGroupLeave = 0x0F05,

    /// <summary>Asks where a share group stands.</summary>
    DescribeShareGroupOffsets = 0x0F06,

    /// <summary>Changes where a share group stands.</summary>
    AlterShareGroupOffsets = 0x0F07,

    /// <summary>Forgets where a share group stands.</summary>
    DeleteShareGroupOffsets = 0x0F08,

    // Consumer Group v2 — KIP-848 (0x10xx) — server-side rebalance, no SyncGroup needed
    /// <summary>Joins, stays in or leaves a group whose partitions the broker hands out.</summary>
    ConsumerGroupHeartbeat = 0x1000,

    /// <summary>Describes groups whose partitions the broker hands out.</summary>
    ConsumerGroupDescribe = 0x1001,

    // Client Telemetry — KIP-714 (0x11xx) — client metrics collection
    /// <summary>Asks which metrics the broker wants from the client.</summary>
    GetTelemetrySubscriptions = 0x1100,

    /// <summary>Sends the client's metrics to the broker.</summary>
    PushTelemetry = 0x1101,

    // Streams Groups — KIP-1071 (0x12xx) — server-side streams rebalance
    /// <summary>Joins, stays in or leaves a group of a stream application.</summary>
    StreamsGroupHeartbeat = 0x1200,

    /// <summary>Describes groups of stream applications.</summary>
    StreamsGroupDescribe = 0x1201,

    // Cross-Topic Transaction operations (0x0Exx)
    /// <summary>Begins a transaction over several topics.</summary>
    CrossTopicTxnBegin = 0x0E00,

    /// <summary>Answers <see cref="CrossTopicTxnBegin"/>.</summary>
    CrossTopicTxnBeginAck = 0x0E01,

    /// <summary>Adds a record to a transaction over several topics.</summary>
    CrossTopicTxnAddWrite = 0x0E02,

    /// <summary>Answers <see cref="CrossTopicTxnAddWrite"/>.</summary>
    CrossTopicTxnAddWriteAck = 0x0E03,

    /// <summary>Commits a transaction over several topics.</summary>
    CrossTopicTxnCommit = 0x0E04,

    /// <summary>Answers <see cref="CrossTopicTxnCommit"/>.</summary>
    CrossTopicTxnCommitAck = 0x0E05,

    /// <summary>Aborts a transaction over several topics.</summary>
    CrossTopicTxnAbort = 0x0E06,

    /// <summary>Answers <see cref="CrossTopicTxnAbort"/>.</summary>
    CrossTopicTxnAbortAck = 0x0E07,

    // Key-Value Store (0x13xx)
    /// <summary>Creates a bucket.</summary>
    KvCreateBucket = 0x1300,

    /// <summary>Deletes a bucket.</summary>
    KvDeleteBucket = 0x1301,

    /// <summary>Lists the buckets.</summary>
    KvListBuckets = 0x1302,

    /// <summary>Reads the value of a key.</summary>
    KvGet = 0x1303,

    /// <summary>Writes the value of a key.</summary>
    KvPut = 0x1304,

    /// <summary>Deletes a key and keeps its history.</summary>
    KvDelete = 0x1305,

    /// <summary>Lists the keys of a bucket.</summary>
    KvListKeys = 0x1306,

    /// <summary>Reads the earlier values of a key.</summary>
    KvHistory = 0x1307,

    /// <summary>Has changes to a bucket sent as they happen.</summary>
    KvWatch = 0x1308,

    /// <summary>Deletes a key with its history.</summary>
    KvPurge = 0x1309,

    // Object Store (0x14xx)
    /// <summary>Creates an object store.</summary>
    ObjCreateStore = 0x1400,

    /// <summary>Writes an object.</summary>
    ObjPutObject = 0x1401,

    /// <summary>Reads an object.</summary>
    ObjGetObject = 0x1402,

    /// <summary>Deletes an object.</summary>
    ObjDeleteObject = 0x1403,

    /// <summary>Lists the objects of a store.</summary>
    ObjListObjects = 0x1404,

    /// <summary>Describes an object without reading it.</summary>
    ObjGetObjectInfo = 0x1405,

    // #60 — inter-broker control plane (0x15xx): native inter-broker RPC so a broker without the
    // Protocol.Kafka plugin can cluster. Definitions only until the native inter-broker server (Inc4)
    // and clients (Inc5-7) are wired; nothing reads these yet.
    /// <summary>The controller tells brokers who leads a partition and who has a copy.</summary>
    InterBrokerLeaderAndIsr = 0x1500,

    /// <summary>The controller tells brokers about the cluster.</summary>
    InterBrokerUpdateMetadata = 0x1501,

    /// <summary>The controller has a broker give up a copy.</summary>
    InterBrokerStopReplica = 0x1502,

    /// <summary>A leader tells the controller whose copies are up to date.</summary>
    InterBrokerAlterPartition = 0x1503,

    /// <summary>A broker makes itself known to the controller.</summary>
    InterBrokerRegistration = 0x1504,

    /// <summary>A broker tells the controller that it is alive.</summary>
    InterBrokerHeartbeat = 0x1505,

    /// <summary>A broker asks the controller to hand on what it leads before it stops.</summary>
    InterBrokerControlledShutdown = 0x1506,

    /// <summary>A transaction's coordinator has leaders write its end to their partitions.</summary>
    InterBrokerWriteTxnMarkers = 0x1507,

    /// <summary>A broker fetches records for its copy.</summary>
    InterBrokerReplicaFetch = 0x1508,

    // #207 — a broker that is not the controller hands a topic creation to the controller.
    /// <summary>A broker hands the creation of a topic to the controller.</summary>
    InterBrokerCreateTopic = 0x1509,

    // #197 — a partition leader asks a transactional id's coordinator about a partition of the transaction.
    /// <summary>A partition's leader asks a transaction's coordinator whether the partition is part of it.</summary>
    InterBrokerVerifyTxnPartition = 0x150A,

    // #228 — a partition leader or group coordinator asks a share partition's share coordinator about its state.
    /// <summary>A broker reads or writes the state of a share partition at its coordinator.</summary>
    InterBrokerShareState = 0x150B,

    // #228 — a broker asks the controller to change a group's config in the metadata log.
    /// <summary>A broker asks the controller to change the settings of a group.</summary>
    InterBrokerGroupConfig = 0x150C,

    // #119 — a broker asks the controller to change a topic's config in the metadata log.
    /// <summary>A broker asks the controller to change the settings of a topic.</summary>
    InterBrokerTopicConfig = 0x150D,

    // #321 — a broker that is not the controller hands a request for more partitions to the controller.
    /// <summary>A broker hands a request for more partitions to the controller.</summary>
    InterBrokerCreatePartitions = 0x150E,

    // #340 — a broker asks the leader of the metadata log for the quorum as the leader knows it.
    /// <summary>A broker asks the leader of the metadata log about the quorum.</summary>
    InterBrokerDescribeQuorum = 0x150F,

    // #341 — a broker hands a change of the metadata log's voters to the log's leader.
    /// <summary>A broker hands a change of the metadata log's voters to its leader.</summary>
    InterBrokerChangeVoter = 0x1510,

    // #297 — a broker that is not the controller hands a request to elect a partition's leader to the controller.
    /// <summary>A broker hands the election of a partition's leader to the controller.</summary>
    InterBrokerElectLeader = 0x1511,

    // A broker that is not the controller hands a topic's deletion to the controller.
    /// <summary>A broker hands the deletion of a topic to the controller.</summary>
    InterBrokerDeleteTopic = 0x1512,

    // #193 — a share partition's leader hands undeliverable records to the leader of the dead letter topic's partition.
    /// <summary>
    /// A share partition's leader hands records that could not be delivered to the leader of the dead letter topic.
    /// </summary>
    InterBrokerDeadLetters = 0x1513,

    // #299 — a broker that describes a topic asks the leaders of its partitions for their offsets.
    /// <summary>A broker asks leaders how far their partitions reach.</summary>
    InterBrokerLeaderOffsets = 0x1514,

    // #335 — a broker hands a record a client of a payload protocol published to the leader of its partition.
    /// <summary>A broker hands records to the partition's leader.</summary>
    InterBrokerForwardRecords = 0x1515,

    // #60 — inter-broker Raft/KRaft consensus (0x16xx). The real consensus already rides a
    // hand-rolled framing on the ReplicationPort (Family B); these opcodes are for unifying it
    // onto the SRWV frame later (Inc8, optional).
    /// <summary>A broker asks for votes to lead the metadata log.</summary>
    RaftRequestVote = 0x1600,

    /// <summary>A broker asks whether it would get votes, before it asks for them.</summary>
    RaftPreVote = 0x1601,

    /// <summary>The leader of the metadata log sends entries to the others.</summary>
    RaftAppendEntries = 0x1602,

    /// <summary>The controller sends metadata to a broker.</summary>
    RaftMetadataUpdatePush = 0x1603,

    // Error response (0xFFxx)
    /// <summary>The request failed; the payload says why.</summary>
    Error = 0xFF00,
}
