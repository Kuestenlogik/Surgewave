namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Error codes for Surgewave native protocol
/// </summary>
public enum SurgewaveErrorCode : ushort
{
    /// <summary>It worked.</summary>
    None = 0,

    /// <summary>Something failed that has no code of its own.</summary>
    UnknownError = 1,

    /// <summary>The request could not be read or makes no sense.</summary>
    InvalidRequest = 2,

    /// <summary>The topic does not exist.</summary>
    TopicNotFound = 3,

    /// <summary>The topic has no such partition.</summary>
    PartitionNotFound = 4,

    /// <summary>Another broker leads the partition.</summary>
    NotLeader = 5,

    /// <summary>The client could not be signed in.</summary>
    AuthenticationFailed = 6,

    /// <summary>The client may not do this.</summary>
    AuthorizationFailed = 7,

    /// <summary>There is no record at this offset.</summary>
    InvalidOffset = 8,

    /// <summary>The record is larger than the topic takes.</summary>
    MessageTooLarge = 9,

    /// <summary>The group does not exist.</summary>
    GroupNotFound = 10,

    /// <summary>The group is spreading its partitions anew; join again.</summary>
    RebalanceInProgress = 11,

    /// <summary>The session does not exist or is over.</summary>
    InvalidSession = 12,

    /// <summary>It took too long.</summary>
    Timeout = 13,

    /// <summary>Join again with the id the answer gives.</summary>
    MemberIdRequired = 14,

    /// <summary>The group does not know the member; join again.</summary>
    UnknownMemberId = 15,

    /// <summary>The group has moved on to another generation.</summary>
    IllegalGeneration = 16,

    /// <summary>The members have no assignment protocol in common.</summary>
    InconsistentGroupProtocol = 17,

    /// <summary>The group still has members.</summary>
    GroupNotEmpty = 18,

    /// <summary>The client may not use the group.</summary>
    GroupAuthorizationFailed = 19,

    /// <summary>Another broker coordinates it.</summary>
    NotCoordinator = 20,

    /// <summary>The coordinator is not ready yet; try again.</summary>
    CoordinatorNotAvailable = 21,

    /// <summary>
    /// The broker failed while it carried out the request, in a way the operation does not account for (#281).
    /// The request may or may not have taken effect; what failed is in the broker's log under the request's id.
    /// </summary>
    InternalError = 22,

    /// <summary>
    /// The request is the controller's to carry out, and no controller took it now: the office is changing hands
    /// (#290). Nothing was done, and asking again may find one.
    /// </summary>
    NotController = 23,

    /// <summary>
    /// A record of the request is one the topic does not take: a record without a key for a compacted topic
    /// (#329). Nothing of the request was appended, and sending it again changes nothing.
    /// </summary>
    InvalidRecord = 24,

    /// <summary>
    /// The request asked for its records to be on every in-sync replica, and the partition has fewer of them than
    /// <c>min.insync.replicas</c> (#282). Nothing was appended.
    /// </summary>
    NotEnoughReplicas = 25,

    /// <summary>
    /// The records were appended to the leader's log, and the in-sync replicas did not confirm them in time (#282).
    /// Sending them again may store them twice.
    /// </summary>
    NotEnoughReplicasAfterAppend = 26,

    // Transaction errors
    /// <summary>A newer instance of the producer has taken over.</summary>
    InvalidProducerEpoch = 30,

    /// <summary>The broker does not know the producer.</summary>
    UnknownProducerId = 31,

    /// <summary>The transaction is not in a state that allows this.</summary>
    InvalidTxnState = 32,

    /// <summary>The transaction was aborted.</summary>
    TransactionAborted = 33,

    /// <summary>Another change to the transaction is still going on; try again.</summary>
    ConcurrentTransactions = 34,

    /// <summary>The transaction took too long and was aborted.</summary>
    TransactionTimeout = 35,

    /// <summary>The records have been written already.</summary>
    DuplicateSequenceNumber = 36,

    /// <summary>Records before these are missing.</summary>
    OutOfOrderSequenceNumber = 37,

    // Security errors
    /// <summary>The broker keeps no access control lists.</summary>
    SecurityDisabled = 40,

    /// <summary>The filter makes no sense.</summary>
    InvalidAclFilter = 41,

    /// <summary>No entry matches.</summary>
    AclNotFound = 42,

    // Config errors
    /// <summary>The value does not fit the setting.</summary>
    InvalidConfig = 50,

    /// <summary>There is no such setting.</summary>
    ConfigNotFound = 51,

    // Leader election errors
    /// <summary>The partition is led as it should be already.</summary>
    ElectionNotNeeded = 60,

    /// <summary>The preferred leader cannot be reached.</summary>
    PreferredLeaderNotAvailable = 61,

    /// <summary>No broker with a copy can lead.</summary>
    EligibleLeadersNotAvailable = 62,

    // Schema Registry errors
    /// <summary>The schema does not exist.</summary>
    SchemaNotFound = 70,

    /// <summary>The subject does not exist.</summary>
    SubjectNotFound = 71,

    /// <summary>The subject has no such version.</summary>
    VersionNotFound = 72,

    /// <summary>The schema does not go with earlier versions.</summary>
    IncompatibleSchema = 73,

    /// <summary>The schema could not be read.</summary>
    InvalidSchema = 74,

    /// <summary>The broker runs no schema registry.</summary>
    SchemaRegistryDisabled = 75,

    // Connect errors
    /// <summary>The connector does not exist.</summary>
    ConnectorNotFound = 80,

    /// <summary>There is a connector of this name already.</summary>
    ConnectorAlreadyExists = 81,

    /// <summary>The connector has no such task.</summary>
    TaskNotFound = 82,

    /// <summary>The connector does not take this configuration.</summary>
    InvalidConnectorConfig = 83,

    /// <summary>The broker runs no connectors.</summary>
    ConnectDisabled = 84,

    /// <summary>The connector failed.</summary>
    ConnectorFailed = 85,

    // Plugin/Marketplace errors
    /// <summary>The broker manages no plugins.</summary>
    PluginManagerDisabled = 90,

    /// <summary>No repository has the plugin.</summary>
    PluginNotFound = 91,

    /// <summary>The plugin is installed already.</summary>
    PluginAlreadyInstalled = 92,

    /// <summary>The plugin could not be installed.</summary>
    PluginInstallFailed = 93,

    /// <summary>The plugin could not be removed.</summary>
    PluginUninstallFailed = 94,

    /// <summary>What the plugin needs could not be found.</summary>
    DependencyResolutionFailed = 95,

    // Streaming errors
    /// <summary>There is a subscription with this id already.</summary>
    SubscriptionAlreadyExists = 110,

    /// <summary>There is no subscription with this id.</summary>
    SubscriptionNotFound = 111,

    /// <summary>The connection has as many subscriptions as it may.</summary>
    MaxSubscriptionsExceeded = 112,

    // Cross-Topic Transaction errors
    /// <summary>The transaction does not exist.</summary>
    CrossTopicTxnNotFound = 100,

    /// <summary>The transaction is not in a state that allows this.</summary>
    CrossTopicTxnInvalidState = 101,

    /// <summary>The transaction took too long and was aborted.</summary>
    CrossTopicTxnTimedOut = 102,

    /// <summary>The transaction has as many records as it may.</summary>
    CrossTopicTxnMaxWritesExceeded = 103,

    /// <summary>The transaction could not be committed.</summary>
    CrossTopicTxnCommitFailed = 104,

    /// <summary>The broker offers no transactions over several topics.</summary>
    CrossTopicTxnDisabled = 105,

    // Key-Value Store errors
    /// <summary>The bucket does not exist.</summary>
    KvBucketNotFound = 120,

    /// <summary>There is a bucket of this name already.</summary>
    KvBucketAlreadyExists = 121,

    /// <summary>The bucket has no such key.</summary>
    KvKeyNotFound = 122,

    /// <summary>The value is larger than the bucket takes.</summary>
    KvValueTooLarge = 123,

    // Object Store errors
    /// <summary>The object store does not exist.</summary>
    ObjStoreNotFound = 130,

    /// <summary>The store has no such object.</summary>
    ObjObjectNotFound = 131,
}
