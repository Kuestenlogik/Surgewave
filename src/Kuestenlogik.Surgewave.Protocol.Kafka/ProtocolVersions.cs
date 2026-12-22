using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>The versions of one API the broker takes, both ends included.</summary>
public readonly record struct ApiVersionRange(ApiKey ApiKey, short Min, short Max);

/// <summary>
/// A request in a version of its API the broker does not take (#322). Its body is not read — the layout of a
/// version the broker does not know is not known either — and, as with Kafka's broker, its connection is closed.
/// </summary>
public sealed class UnsupportedApiVersionException(ApiKey apiKey, short apiVersion, ApiVersionRange taken)
    : Exception(
        $"{apiKey} request in version {apiVersion}: this broker takes versions {taken.Min} to {taken.Max}")
{
    public ApiKey ApiKey { get; } = apiKey;

    public short ApiVersion { get; } = apiVersion;
}

/// <summary>
/// A request of an API this broker has no handler for (#249). As with Kafka's broker, its connection is closed: a
/// client that asked which APIs the broker takes does not send it.
/// </summary>
public sealed class UnansweredApiException(ApiKey apiKey) : Exception($"{apiKey} request: this broker does not serve the API")
{
    public ApiKey ApiKey { get; } = apiKey;
}

/// <summary>
/// Centralized Kafka protocol version information and feature detection.
/// This class provides a single source of truth for protocol version thresholds
/// to avoid scattered version checks throughout the codebase.
/// </summary>
public static class ProtocolVersions
{
    /// <summary>
    /// The versions of each API this broker takes from a client: what ApiVersions answers, and what a request is
    /// held against before its body is read (#322).
    /// </summary>
    /// <remarks>
    /// The ranges were literals in the ApiVersions answer and nothing else knew them: a request above its API's
    /// maximum was read with the newest layout the broker has, which for a version with new fields reads them as
    /// something else. An API the broker answers without advertising it is in <see cref="Unadvertised"/>.
    /// </remarks>
    public static IReadOnlyList<ApiVersionRange> Advertised { get; } =
    [
        // Core Client APIs
        // Note: MinVersion=0 enables compression support detection in librdkafka.
        new(ApiKey.Produce, 0, 13),  // Kafka: 3-13, 0+ for librdkafka compression
        new(ApiKey.Fetch, 4, 18),  // Kafka: 4-18
        new(ApiKey.ListOffsets, 1, 11),  // Kafka: 1-11
        new(ApiKey.Metadata, 0, 13),  // Kafka: 0-13

        // Consumer Group APIs
        new(ApiKey.OffsetCommit, 2, 10),  // Kafka: 2-10
        new(ApiKey.OffsetFetch, 1, 10),  // Kafka: 1-10
        new(ApiKey.FindCoordinator, 0, 6),  // Kafka: 0-6
        new(ApiKey.JoinGroup, 0, 9),  // Kafka: 0-9
        new(ApiKey.Heartbeat, 0, 4),  // Kafka: 0-4
        new(ApiKey.LeaveGroup, 0, 5),  // Kafka: 0-5
        new(ApiKey.SyncGroup, 0, 5),  // Kafka: 0-5
        new(ApiKey.DescribeGroups, 0, 6),  // Kafka: 0-6
        new(ApiKey.ListGroups, 0, 6),  // Kafka: 0-6
        new(ApiKey.DeleteGroups, 0, 3),  // Kafka: 0-3

        // Auth APIs
        new(ApiKey.SaslHandshake, 0, 1),  // Kafka: 0-1
        new(ApiKey.ApiVersions, 0, ApiVersionsRequest.MaxSupportedVersion),  // Kafka: 0-5 (was 0-4)
        new(ApiKey.SaslAuthenticate, 0, 2),  // Kafka: 0-2

        // Topic & Partition Admin APIs
        new(ApiKey.CreateTopics, 2, 7),  // Kafka: 2-7
        new(ApiKey.DeleteTopics, 1, 6),  // Kafka: 1-6
        new(ApiKey.DeleteRecords, 0, 2),  // Kafka: 0-2
        new(ApiKey.CreatePartitions, 0, 3),  // Kafka: 0-3
        new(ApiKey.DescribeTopicPartitions, 0, 0),  // Kafka: 0

        // Transaction APIs
        new(ApiKey.InitProducerId, 0, 6),  // Kafka: 0-6 (was 0-4)
        // v4+ is the inter-broker batched form (KIP-890 verification), which this broker neither sends nor parses;
        // Kafka's clients send v3 at most (AddPartitionsToTxnRequest.Builder.forClient).
        new(ApiKey.AddPartitionsToTxn, 0, 3),  // Kafka: 0-5, clients 0-3
        new(ApiKey.AddOffsetsToTxn, 0, 4),  // Kafka: 0-4
        new(ApiKey.EndTxn, 0, 5),  // Kafka: 0-5 (was 0-3)
        new(ApiKey.TxnOffsetCommit, 0, 6),  // Kafka: 0-6 (KIP-1319: topic IDs)
        new(ApiKey.DescribeTransactions, 0, 0),  // Kafka: 0
        new(ApiKey.ListTransactions, 0, 2),  // Kafka: 0-2

        // Config APIs
        new(ApiKey.DescribeConfigs, 1, 4),  // Kafka: 1-4 (min was 0)
        new(ApiKey.AlterConfigs, 0, 2),  // Kafka: 0-2
        new(ApiKey.IncrementalAlterConfigs, 0, 1),  // Kafka: 0-1
        new(ApiKey.ListConfigResources, 0, 1),  // Kafka: 0-1

        // ACL APIs
        new(ApiKey.DescribeAcls, 1, 3),  // Kafka: 1-3 (was 0-2)
        new(ApiKey.CreateAcls, 1, 3),  // Kafka: 1-3 (was 0-2)
        new(ApiKey.DeleteAcls, 1, 3),  // Kafka: 1-3 (was 0-2)

        // Delegation Token APIs
        new(ApiKey.CreateDelegationToken, 1, 3),  // Kafka: 1-3
        new(ApiKey.RenewDelegationToken, 1, 2),  // Kafka: 1-2
        new(ApiKey.ExpireDelegationToken, 1, 2),  // Kafka: 1-2
        new(ApiKey.DescribeDelegationToken, 1, 3),  // Kafka: 1-3

        // Quota APIs
        new(ApiKey.DescribeClientQuotas, 0, 1),  // Kafka: 0-1
        new(ApiKey.AlterClientQuotas, 0, 1),  // Kafka: 0-1

        // SCRAM APIs
        new(ApiKey.DescribeUserScramCredentials, 0, 0),  // Kafka: 0
        new(ApiKey.AlterUserScramCredentials, 0, 0),  // Kafka: 0

        // Cluster & Log APIs
        new(ApiKey.DescribeCluster, 0, 2),  // Kafka: 0-2
        new(ApiKey.DescribeQuorum, 0, 2),  // Kafka: 0-2

        // The voters of the metadata log (KIP-853, #341). UpdateRaftVoter is a controller's request to the leader
        // and is on Kafka's controller listener alone: not advertised to clients here either.
        new(ApiKey.AddRaftVoter, 0, 1),  // Kafka: 0-1
        new(ApiKey.RemoveRaftVoter, 0, 0),  // Kafka: 0
        new(ApiKey.DescribeProducers, 0, 0),  // Kafka: 0
        new(ApiKey.DescribeLogDirs, 1, 5),  // Kafka: 1-5
        new(ApiKey.AlterReplicaLogDirs, 1, 2),  // Kafka: 1-2
        new(ApiKey.ElectLeaders, 0, 2),  // Kafka: 0-2

        // Partition Reassignment APIs
        new(ApiKey.AlterPartitionReassignments, 0, 1),  // Kafka: 0-1
        new(ApiKey.ListPartitionReassignments, 0, 0),  // Kafka: 0
        new(ApiKey.OffsetDelete, 0, 0),  // Kafka: 0

        // Consumer Group v2 (KIP-848). librdkafka 2.4+ refuses to start the
        // next-gen consumer flow unless ConsumerGroupHeartbeatRequest v1 is
        // advertised — its check is `Required feature not supported by broker`.
        new(ApiKey.ConsumerGroupHeartbeat, 0, 1),
        new(ApiKey.ConsumerGroupDescribe, 0, 1),

        // Client Telemetry (KIP-714)
        new(ApiKey.GetTelemetrySubscriptions, 0, 0),  // Kafka: 0
        new(ApiKey.PushTelemetry, 0, 0),  // Kafka: 0

        // Share Groups (KIP-932)
        new(ApiKey.ShareGroupHeartbeat, 1, 1),  // Kafka: 1
        new(ApiKey.ShareGroupDescribe, 1, 1),  // Kafka: 1
        new(ApiKey.ShareFetch, 1, 2),  // Kafka: 1-2
        new(ApiKey.ShareAcknowledge, 1, 2),  // Kafka: 1-2
        new(ApiKey.DescribeShareGroupOffsets, 0, 1),  // Kafka: 0-1
        new(ApiKey.AlterShareGroupOffsets, 0, 0),  // Kafka: 0
        new(ApiKey.DeleteShareGroupOffsets, 0, 0),  // Kafka: 0

        // Streams Group Protocol (KIP-1071)
        // StreamsGroup stays at v0 (#133). Before offering v1 (KIP-1331, stable since Kafka be4d31c869):
        // the heartbeat response's AcceptableRecoveryLag becomes an int64 in another slot, and the describe
        // request gains IncludeTopologyDescription — both marked at the code. RequestSchemaConformanceTests
        // and ResponseSchemaConformanceTests check every advertised version, so a bump without them fails.
        new(ApiKey.StreamsGroupHeartbeat, 0, 0),  // Kafka: 0-1
        new(ApiKey.StreamsGroupDescribe, 0, 0),  // Kafka: 0-1
    ];

    /// <summary>
    /// The versions of each API this broker takes without telling a client of it (#327): what brokers ask of one
    /// another. A request for one of them is held against its range like any other. An API in neither table is not
    /// taken at all.
    /// </summary>
    /// <remarks>
    /// Kafka has most of these on its controller listener alone. Surgewave's brokers speak their own protocol to each
    /// other; a cluster with a broker that does not know it yet reports ISR changes (AlterPartition 1) and writes
    /// transaction markers (WriteTxnMarkers 1) in Kafka's. The metadata log is replicated in Surgewave's protocol only:
    /// Vote, BeginQuorumEpoch, EndQuorumEpoch and FetchSnapshot are not taken.
    /// </remarks>
    public static IReadOnlyList<ApiVersionRange> Unadvertised { get; } =
    [
        new(ApiKey.WriteTxnMarkers, 1, 2),  // Kafka: 1-2; 1 is laid out as a Surgewave broker before v0.4.0 sends it
        new(ApiKey.AlterPartition, 0, 3),  // Kafka: 2-3; 0-1 name the topic, which is what a Surgewave broker sends
        new(ApiKey.BrokerRegistration, 0, 4),  // Kafka: 0-4
        new(ApiKey.BrokerHeartbeat, 0, 2),  // Kafka: 0-2
        new(ApiKey.UpdateRaftVoter, 0, 0),  // Kafka: 0
    ];

    // Indexed by API key: the request path asks for every request.
    private static readonly ApiVersionRange?[] s_advertisedByKey = IndexByKey(Advertised);
    private static readonly ApiVersionRange?[] s_takenByKey = IndexByKey([.. Advertised, .. Unadvertised]);

    private static ApiVersionRange?[] IndexByKey(IReadOnlyList<ApiVersionRange> ranges)
    {
        var byKey = new ApiVersionRange?[ranges.Max(r => (short)r.ApiKey) + 1];
        foreach (var range in ranges)
            byKey[(short)range.ApiKey] = range;
        return byKey;
    }

    /// <summary>
    /// The versions of <paramref name="apiKey"/> the broker advertises, where it advertises the API.
    /// </summary>
    public static bool TryGetAdvertised(ApiKey apiKey, out ApiVersionRange range)
        => TryGet(s_advertisedByKey, apiKey, out range);

    /// <summary>
    /// The versions of <paramref name="apiKey"/> the broker reads, advertised or not; false for an API it does not
    /// take.
    /// </summary>
    public static bool TryGetTaken(ApiKey apiKey, out ApiVersionRange range)
        => TryGet(s_takenByKey, apiKey, out range);

    private static bool TryGet(ApiVersionRange?[] byKey, ApiKey apiKey, out ApiVersionRange range)
    {
        var key = (short)apiKey;
        if (key >= 0 && key < byKey.Length && byKey[key] is { } found)
        {
            range = found;
            return true;
        }

        range = default;
        return false;
    }

    /// <summary>
    /// Whether a request of this version is outside what the broker advertises for its API: one it must not read.
    /// False for an API that is not advertised.
    /// </summary>
    public static bool IsOutsideAdvertised(ApiKey apiKey, short apiVersion)
        => TryGetAdvertised(apiKey, out var range) && (apiVersion < range.Min || apiVersion > range.Max);

    /// <summary>
    /// Determines if a given API version uses the flexible format (compact strings/arrays, tagged fields).
    /// These thresholds are derived from Kafka's JSON schema definitions:
    /// kafka/clients/src/main/resources/common/message/*.json
    /// </summary>
    public static bool IsFlexible(ApiKey apiKey, short apiVersion)
    {
        return apiKey switch
        {
            // Core Client APIs
            ApiKey.Produce => apiVersion >= 9,           // flexibleVersions: "9+"
            ApiKey.Fetch => apiVersion >= 12,            // flexibleVersions: "12+"
            ApiKey.ListOffsets => apiVersion >= 6,       // flexibleVersions: "6+"
            ApiKey.Metadata => apiVersion >= 9,          // flexibleVersions: "9+"

            // Consumer Group APIs
            ApiKey.OffsetCommit => apiVersion >= 8,      // flexibleVersions: "8+"
            ApiKey.OffsetFetch => apiVersion >= 6,       // flexibleVersions: "6+"
            ApiKey.FindCoordinator => apiVersion >= 3,   // flexibleVersions: "3+"
            ApiKey.JoinGroup => apiVersion >= 6,         // flexibleVersions: "6+"
            ApiKey.Heartbeat => apiVersion >= 4,         // flexibleVersions: "4+"
            ApiKey.LeaveGroup => apiVersion >= 4,        // flexibleVersions: "4+"
            ApiKey.SyncGroup => apiVersion >= 4,         // flexibleVersions: "4+"
            ApiKey.DescribeGroups => apiVersion >= 5,    // flexibleVersions: "5+"
            ApiKey.ListGroups => apiVersion >= 3,        // flexibleVersions: "3+"

            // Admin APIs
            ApiKey.CreateTopics => apiVersion >= 5,      // flexibleVersions: "5+"
            ApiKey.DeleteTopics => apiVersion >= 4,      // flexibleVersions: "4+"
            ApiKey.DeleteRecords => apiVersion >= 2,     // flexibleVersions: "2+"
            ApiKey.CreatePartitions => apiVersion >= 2,  // flexibleVersions: "2+"
            ApiKey.DescribeConfigs => apiVersion >= 4,   // flexibleVersions: "4+"
            ApiKey.AlterConfigs => apiVersion >= 2,      // flexibleVersions: "2+"
            ApiKey.IncrementalAlterConfigs => apiVersion >= 1, // flexibleVersions: "1+"
            ApiKey.DescribeAcls => apiVersion >= 2,      // flexibleVersions: "2+"
            ApiKey.CreateAcls => apiVersion >= 2,        // flexibleVersions: "2+"
            ApiKey.DeleteAcls => apiVersion >= 2,        // flexibleVersions: "2+"

            ApiKey.AlterReplicaLogDirs => apiVersion >= 2,          // flexibleVersions: "2+"
            ApiKey.DescribeLogDirs => apiVersion >= 2,              // flexibleVersions: "2+"
            ApiKey.CreateDelegationToken => apiVersion >= 2,        // flexibleVersions: "2+"
            ApiKey.RenewDelegationToken => apiVersion >= 2,         // flexibleVersions: "2+"
            ApiKey.ExpireDelegationToken => apiVersion >= 2,        // flexibleVersions: "2+"
            ApiKey.DescribeDelegationToken => apiVersion >= 2,      // flexibleVersions: "2+"
            ApiKey.DeleteGroups => apiVersion >= 2,                 // flexibleVersions: "2+"
            ApiKey.ElectLeaders => apiVersion >= 2,                 // flexibleVersions: "2+"
            ApiKey.AlterPartitionReassignments => true,             // flexibleVersions: "0+"
            ApiKey.ListPartitionReassignments => true,              // flexibleVersions: "0+"
            ApiKey.OffsetDelete => apiVersion >= 1,                 // flexibleVersions: "1+"
            ApiKey.DescribeClientQuotas => apiVersion >= 1,         // flexibleVersions: "1+"
            ApiKey.AlterClientQuotas => apiVersion >= 1,            // flexibleVersions: "1+"
            ApiKey.DescribeUserScramCredentials => true,            // flexibleVersions: "0+"
            ApiKey.AlterUserScramCredentials => true,               // flexibleVersions: "0+"
            ApiKey.DescribeCluster => true,                         // flexibleVersions: "0+"
            // Its request header has tagged fields: read without them, the body began a byte early and no
            // DescribeQuorum a Kafka client sent could be parsed (#340).
            ApiKey.DescribeQuorum => true,                          // flexibleVersions: "0+"
            ApiKey.DescribeProducers => true,                       // flexibleVersions: "0+"
            ApiKey.DescribeTransactions => true,                    // flexibleVersions: "0+"
            ApiKey.ListTransactions => true,                        // flexibleVersions: "0+"
            ApiKey.ListConfigResources => true,                     // flexibleVersions: "0+"
            ApiKey.DescribeTopicPartitions => true,                 // flexibleVersions: "0+"

            // Transaction APIs
            ApiKey.InitProducerId => apiVersion >= 2,    // flexibleVersions: "2+"
            ApiKey.AddPartitionsToTxn => apiVersion >= 3,// flexibleVersions: "3+"
            ApiKey.AddOffsetsToTxn => apiVersion >= 3,   // flexibleVersions: "3+"
            ApiKey.EndTxn => apiVersion >= 3,            // flexibleVersions: "3+"
            ApiKey.TxnOffsetCommit => apiVersion >= 3,   // flexibleVersions: "3+"

            // Auth APIs
            ApiKey.SaslHandshake => false,               // flexibleVersions: "none"
            ApiKey.SaslAuthenticate => apiVersion >= 2,  // flexibleVersions: "2+"
            ApiKey.ApiVersions => apiVersion >= 3,       // flexibleVersions: "3+"

            // Inter-broker APIs
            ApiKey.LeaderAndIsr => apiVersion >= 4,      // flexibleVersions: "4+"
            ApiKey.StopReplica => apiVersion >= 2,       // flexibleVersions: "2+"
            ApiKey.UpdateMetadata => apiVersion >= 6,    // flexibleVersions: "6+"
            ApiKey.ControlledShutdown => apiVersion >= 3,// flexibleVersions: "3+"
            ApiKey.AlterPartition => true,               // flexibleVersions: "0+"

            // KRaft Cluster Membership APIs (always flexible)
            ApiKey.BrokerRegistration => true,           // flexibleVersions: "0+"
            ApiKey.BrokerHeartbeat => true,              // flexibleVersions: "0+"

            // KIP-848 next-gen Consumer Group Protocol (always flexible)
            ApiKey.ConsumerGroupHeartbeat => true,       // flexibleVersions: "0+"
            ApiKey.ConsumerGroupDescribe => true,        // flexibleVersions: "0+"

            // KIP-932 Share Groups (always flexible)
            ApiKey.ShareGroupHeartbeat => true,          // flexibleVersions: "0+"
            ApiKey.ShareGroupDescribe => true,           // flexibleVersions: "0+"
            ApiKey.ShareFetch => true,                   // flexibleVersions: "0+"
            ApiKey.ShareAcknowledge => true,             // flexibleVersions: "0+"
            ApiKey.InitializeShareGroupState => true,    // flexibleVersions: "0+"
            ApiKey.ReadShareGroupState => true,          // flexibleVersions: "0+"
            ApiKey.WriteShareGroupState => true,         // flexibleVersions: "0+"
            ApiKey.DeleteShareGroupState => true,        // flexibleVersions: "0+"
            ApiKey.ReadShareGroupStateSummary => true,   // flexibleVersions: "0+"
            ApiKey.DescribeShareGroupOffsets => true,    // flexibleVersions: "0+"
            ApiKey.AlterShareGroupOffsets => true,       // flexibleVersions: "0+"
            ApiKey.DeleteShareGroupOffsets => true,      // flexibleVersions: "0+"

            // KIP-1071 Streams Group Protocol (always flexible)
            ApiKey.StreamsGroupHeartbeat => true,        // flexibleVersions: "0+"
            ApiKey.StreamsGroupDescribe => true,         // flexibleVersions: "0+"

            // KIP-714 Client Telemetry (always flexible)
            ApiKey.GetTelemetrySubscriptions => true,    // flexibleVersions: "0+"
            ApiKey.PushTelemetry => true,                // flexibleVersions: "0+"

            // KIP-853 Dynamic Raft Voters (always flexible)
            ApiKey.AddRaftVoter => true,                 // flexibleVersions: "0+"
            ApiKey.RemoveRaftVoter => true,              // flexibleVersions: "0+"
            ApiKey.UpdateRaftVoter => true,              // flexibleVersions: "0+"
            ApiKey.Vote => true,                         // flexibleVersions: "0+"
            ApiKey.BeginQuorumEpoch => apiVersion >= 1,  // flexibleVersions: "1+"
            ApiKey.EndQuorumEpoch => apiVersion >= 1,    // flexibleVersions: "1+"
            ApiKey.FetchSnapshot => true,                // flexibleVersions: "0+"
            ApiKey.ControllerRegistration => true,       // flexibleVersions: "0+"

            // Between brokers and controller, and cluster administration
            ApiKey.OffsetForLeaderEpoch => apiVersion >= 4, // flexibleVersions: "4+"
            ApiKey.WriteTxnMarkers => apiVersion >= 1,   // flexibleVersions: "1+"
            ApiKey.UpdateFeatures => true,               // flexibleVersions: "0+"
            ApiKey.Envelope => true,                     // flexibleVersions: "0+"
            ApiKey.UnregisterBroker => true,             // flexibleVersions: "0+"
            ApiKey.AllocateProducerIds => true,          // flexibleVersions: "0+"
            ApiKey.AssignReplicasToDirs => true,         // flexibleVersions: "0+"

            _ => false
        };
    }

    /// <summary>
    /// Version-specific feature flags for each API.
    /// These define when specific features were introduced in the Kafka protocol.
    /// </summary>
    public static class Features
    {
        /// <summary>
        /// Produce API feature versions
        /// </summary>
        public static class Produce
        {
            /// <summary>TransactionalId support (v3+)</summary>
            public const short TransactionalIdVersion = 3;

            /// <summary>Flexible format (v9+)</summary>
            public const short FlexibleVersion = 9;
        }

        /// <summary>
        /// Fetch API feature versions
        /// </summary>
        public static class Fetch
        {
            /// <summary>MaxBytes field (v3+)</summary>
            public const short MaxBytesVersion = 3;

            /// <summary>IsolationLevel field (v4+)</summary>
            public const short IsolationLevelVersion = 4;

            /// <summary>LogStartOffset in response (v5+)</summary>
            public const short LogStartOffsetVersion = 5;

            /// <summary>Session support (v7+)</summary>
            public const short SessionVersion = 7;

            /// <summary>CurrentLeaderEpoch field (v9+)</summary>
            public const short CurrentLeaderEpochVersion = 9;

            /// <summary>PreferredReadReplica in response (v11+)</summary>
            public const short PreferredReadReplicaVersion = 11;

            /// <summary>Flexible format (v12+)</summary>
            public const short FlexibleVersion = 12;

            /// <summary>LastFetchedEpoch field (v12+)</summary>
            public const short LastFetchedEpochVersion = 12;
        }

        /// <summary>
        /// Metadata API feature versions
        /// </summary>
        public static class Metadata
        {
            /// <summary>Flexible format (v9+)</summary>
            public const short FlexibleVersion = 9;
        }

        /// <summary>
        /// OffsetCommit API feature versions
        /// </summary>
        public static class OffsetCommit
        {
            /// <summary>Flexible format (v8+)</summary>
            public const short FlexibleVersion = 8;
        }

        /// <summary>
        /// OffsetFetch API feature versions
        /// </summary>
        public static class OffsetFetch
        {
            /// <summary>Flexible format (v6+)</summary>
            public const short FlexibleVersion = 6;
        }

        /// <summary>
        /// ListOffsets API feature versions
        /// </summary>
        public static class ListOffsets
        {
            /// <summary>Flexible format (v6+)</summary>
            public const short FlexibleVersion = 6;
        }

        /// <summary>
        /// JoinGroup API feature versions
        /// </summary>
        public static class JoinGroup
        {
            /// <summary>Flexible format (v6+)</summary>
            public const short FlexibleVersion = 6;
        }

        /// <summary>
        /// SyncGroup API feature versions
        /// </summary>
        public static class SyncGroup
        {
            /// <summary>Flexible format (v4+)</summary>
            public const short FlexibleVersion = 4;
        }

        /// <summary>
        /// Heartbeat API feature versions
        /// </summary>
        public static class Heartbeat
        {
            /// <summary>Flexible format (v4+)</summary>
            public const short FlexibleVersion = 4;
        }

        /// <summary>
        /// FindCoordinator API feature versions
        /// </summary>
        public static class FindCoordinator
        {
            /// <summary>Flexible format (v3+)</summary>
            public const short FlexibleVersion = 3;

            /// <summary>Batch coordinator lookup with CoordinatorKeys array (v4+)</summary>
            public const short BatchLookupVersion = 4;
        }

        /// <summary>
        /// InitProducerId API feature versions
        /// </summary>
        public static class InitProducerId
        {
            /// <summary>Flexible format (v2+)</summary>
            public const short FlexibleVersion = 2;
        }
    }

}

/// <summary>
/// Extension methods for convenient version checking
/// </summary>
public static class ProtocolVersionExtensions
{
    /// <summary>
    /// Checks if this request uses the flexible format
    /// </summary>
    public static bool IsFlexible(this KafkaRequest request)
    {
        return ProtocolVersions.IsFlexible(request.ApiKey, request.ApiVersion);
    }
}
