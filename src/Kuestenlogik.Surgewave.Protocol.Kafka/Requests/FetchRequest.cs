namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka Fetch request (v4-18)
/// v15: Deprecated ReplicaId (use ReplicaState tagged field instead)
/// v17: Adds ReplicaDirectoryId (UUID) for KIP-858 tiered storage
/// </summary>
public sealed partial class FetchRequest : KafkaRequest
{
    /// <summary>The isolation level that gives all records.</summary>
    public const byte ReadUncommitted = 0;

    /// <summary>The isolation level that leaves out open and aborted transactions.</summary>
    public const byte ReadCommitted = 1;

    /// <summary>The broker ID of the follower, of -1 if this request is from a consumer.</summary>
    public required int ReplicaId { get; init; }

    /// <summary>The maximum time in milliseconds to wait for the response.</summary>
    public required int MaxWaitMs { get; init; }

    /// <summary>The minimum bytes to accumulate in the response.</summary>
    public required int MinBytes { get; init; }

    /// <summary>The maximum bytes to fetch.  See KIP-74 for cases where this limit may not be honored.</summary>
    public required int MaxBytes { get; init; }

    /// <summary>
    /// This setting controls the visibility of transactional records. Using READ_UNCOMMITTED (isolation_level = 0)
    /// makes all records visible. With READ_COMMITTED (isolation_level = 1), non-transactional and COMMITTED
    /// transactional records are visible. To be more concrete, READ_COMMITTED returns all data from offsets smaller
    /// than the current LSO (last stable offset), and enables the inclusion of the list of aborted transactions in
    /// the result, which allows consumers to discard ABORTED transactional records.
    /// </summary>
    public byte IsolationLevel { get; init; } = ReadUncommitted; // 0 = READ_UNCOMMITTED, 1 = READ_COMMITTED
    /// <summary>The fetch session ID (v7+)</summary>
    public int SessionId { get; init; }
    /// <summary>The fetch session epoch (v7+)</summary>
    public int SessionEpoch { get; init; } = -1;
    /// <summary>Rack ID of the consumer (v11+)</summary>
    public string? RackId { get; init; }

    /// <summary>The topics to fetch.</summary>
    public required List<FetchTopic> Topics { get; init; }
    /// <summary>Partitions to remove from incremental fetch (v7+)</summary>
    public List<ForgottenTopic>? ForgottenTopicsData { get; init; }

    /// <summary>
    /// Cluster ID for cluster verification (v12+ tagged field, tag 0).
    /// Used to reject fetch requests destined for wrong clusters.
    /// </summary>
    public string? ClusterId { get; init; }

    /// <summary>
    /// Replica state information for follower fetches (v12+ tagged field, tag 1).
    /// Replaces ReplicaId for specifying follower state in v15+.
    /// </summary>
    public ReplicaStateInfo? ReplicaState { get; init; }

    /// <summary>
    /// Replica state for follower fetches.
    /// </summary>
    public sealed class ReplicaStateInfo
    {
        /// <summary>The replica ID of the follower, or -1 if this is a consumer.</summary>
        public required int ReplicaId { get; init; }
        /// <summary>The epoch of the replica.</summary>
        public required long ReplicaEpoch { get; init; }
    }

    /// <summary>A topic, as the request carries it.</summary>
    public sealed class FetchTopic
    {
        /// <summary>Topic name (v0-12), null for v13+</summary>
        public string? Topic { get; init; }
        /// <summary>Topic ID (v13+)</summary>
        public Guid TopicId { get; init; }

        /// <summary>The partitions to fetch.</summary>
        public required List<FetchPartition> Partitions { get; init; }
    }

    /// <summary>A partition, as the request carries it.</summary>
    public sealed class FetchPartition
    {
        /// <summary>The partition index.</summary>
        public required int Partition { get; init; }
        /// <summary>The current leader epoch (v9+), -1 if not specified</summary>
        public int CurrentLeaderEpoch { get; init; } = -1;

        /// <summary>The message offset.</summary>
        public required long FetchOffset { get; init; }
        /// <summary>The epoch of the last fetched record (v12+), -1 if none</summary>
        public int LastFetchedEpoch { get; init; } = -1;
        /// <summary>The earliest available offset of the follower replica (v5+)</summary>
        public long LogStartOffset { get; init; } = -1;

        /// <summary>The maximum bytes to fetch.  See KIP-74 for cases where this limit may not be honored.</summary>
        public required int MaxBytes { get; init; }
        /// <summary>The directory ID of the replica (v17+, KIP-858)</summary>
        public Guid ReplicaDirectoryId { get; init; }
        /// <summary>The high watermark the replica knows (v18+, KIP-1166); <see cref="long.MaxValue"/> when it knows none</summary>
        public long HighWatermark { get; init; } = long.MaxValue;
    }

    /// <summary>A topic to leave out of the session from now on, as the request carries it.</summary>
    public sealed class ForgottenTopic
    {
        /// <summary>The topic name.</summary>
        public string? Topic { get; init; }

        /// <summary>The unique topic ID.</summary>
        public Guid TopicId { get; init; }

        /// <summary>The partitions indexes to forget.</summary>
        public required List<int> Partitions { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 12;
        bool usesTopicId = ApiVersion >= 13;

        // Request header
        WriteHeader(writer);

        // Request body
        // v15+ (KIP-903): the replica id left the body, a follower names itself in the ReplicaState tagged field
        if (ApiVersion < 15)
            writer.WriteInt32(ReplicaId);

        writer.WriteInt32(MaxWaitMs);
        writer.WriteInt32(MinBytes);
        writer.WriteInt32(MaxBytes);

        if (ApiVersion >= 4)
            writer.WriteInt8((sbyte)IsolationLevel);

        if (ApiVersion >= 7)
        {
            writer.WriteInt32(SessionId);
            writer.WriteInt32(SessionEpoch);
        }

        // Topics array
        if (isFlexible)
            writer.WriteVarInt(Topics.Count + 1);
        else
            writer.WriteInt32(Topics.Count);

        foreach (var topic in Topics)
        {
            if (usesTopicId)
            {
                writer.WriteUuid(topic.TopicId);
            }
            else if (isFlexible)
            {
                writer.WriteCompactString(topic.Topic);
            }
            else
            {
                writer.WriteString(topic.Topic);
            }

            // Partitions array
            if (isFlexible)
                writer.WriteVarInt(topic.Partitions.Count + 1);
            else
                writer.WriteInt32(topic.Partitions.Count);

            foreach (var partition in topic.Partitions)
            {
                writer.WriteInt32(partition.Partition);

                if (ApiVersion >= 9)
                    writer.WriteInt32(partition.CurrentLeaderEpoch);

                writer.WriteInt64(partition.FetchOffset);

                if (ApiVersion >= 12)
                    writer.WriteInt32(partition.LastFetchedEpoch);

                if (ApiVersion >= 5)
                    writer.WriteInt64(partition.LogStartOffset);

                writer.WriteInt32(partition.MaxBytes);

                // Partition tagged fields, each written only when set: ReplicaDirectoryId (v17+, KIP-858) is
                // tag 0, HighWatermark (v18+, KIP-1166) tag 1
                if (isFlexible)
                {
                    var hasDirectory = ApiVersion >= 17 && partition.ReplicaDirectoryId != Guid.Empty;
                    var hasHighWatermark = ApiVersion >= 18 && partition.HighWatermark != long.MaxValue;
                    writer.WriteVarInt((hasDirectory ? 1 : 0) + (hasHighWatermark ? 1 : 0));

                    if (hasDirectory)
                    {
                        writer.WriteVarInt(0);  // tag
                        writer.WriteVarInt(16); // size
                        writer.WriteUuid(partition.ReplicaDirectoryId);
                    }

                    if (hasHighWatermark)
                    {
                        writer.WriteVarInt(1); // tag
                        writer.WriteVarInt(8); // size
                        writer.WriteInt64(partition.HighWatermark);
                    }
                }
            }

            // Topic tagged fields
            if (isFlexible)
                writer.WriteVarInt(0);
        }

        // ForgottenTopicsData (v7+)
        if (ApiVersion >= 7)
        {
            var forgotten = ForgottenTopicsData ?? [];
            if (isFlexible)
                writer.WriteVarInt(forgotten.Count + 1);
            else
                writer.WriteInt32(forgotten.Count);

            foreach (var forgottenTopic in forgotten)
            {
                if (usesTopicId)
                {
                    writer.WriteUuid(forgottenTopic.TopicId);
                }
                else if (isFlexible)
                {
                    writer.WriteCompactString(forgottenTopic.Topic);
                }
                else
                {
                    writer.WriteString(forgottenTopic.Topic);
                }

                // Partitions array
                if (isFlexible)
                    writer.WriteVarInt(forgottenTopic.Partitions.Count + 1);
                else
                    writer.WriteInt32(forgottenTopic.Partitions.Count);

                foreach (var part in forgottenTopic.Partitions)
                    writer.WriteInt32(part);

                // Forgotten topic tagged fields
                if (isFlexible)
                    writer.WriteVarInt(0);
            }
        }

        // RackId (v11+)
        if (ApiVersion >= 11)
        {
            if (isFlexible)
                writer.WriteCompactString(RackId ?? "");
            else
                writer.WriteString(RackId ?? "");
        }

        // Body tagged fields (v12+: ClusterId = tag 0, ReplicaState = tag 1)
        if (isFlexible)
        {
            // v15+ has no other place for the replica id; a consumer (-1) is the default and is left out
            var replicaState = ReplicaState ?? (ApiVersion >= 15 && ReplicaId >= 0
                ? new ReplicaStateInfo { ReplicaId = ReplicaId, ReplicaEpoch = -1 }
                : null);

            var tagCount = 0;
            if (ClusterId != null) tagCount++;
            if (replicaState != null) tagCount++;

            writer.WriteVarInt(tagCount);

            // Tag 0: ClusterId (nullable string)
            if (ClusterId != null)
            {
                writer.WriteVarInt(0); // Tag 0
                using var clusterWriter = new KafkaProtocolWriter(64);
                clusterWriter.WriteCompactString(ClusterId);
                var clusterData = clusterWriter.WrittenSpan;
                writer.WriteVarInt(clusterData.Length);
                writer.WriteRaw(clusterData);
            }

            // Tag 1: ReplicaState
            if (replicaState != null)
            {
                writer.WriteVarInt(1); // Tag 1
                using var replicaWriter = new KafkaProtocolWriter(16);
                replicaWriter.WriteInt32(replicaState.ReplicaId);
                replicaWriter.WriteInt64(replicaState.ReplicaEpoch);
                replicaWriter.WriteVarInt(0); // No nested tagged fields
                var replicaData = replicaWriter.WrittenSpan;
                writer.WriteVarInt(replicaData.Length);
                writer.WriteRaw(replicaData);
            }
        }
    }

}

/// <summary>
/// Kafka Fetch response (v4-18)
/// v16+: NodeEndpoints tagged field support
/// v17: Adds ReplicaDirectoryId to partition (KIP-858)
/// v18: Adds HighWatermark to AbortedTransaction (KIP-405)
/// </summary>
public sealed class FetchResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public required int ThrottleTimeMs { get; init; }
    /// <summary>Top level response error code (v7+)</summary>
    public ErrorCode ErrorCode { get; init; } = ErrorCode.None;
    /// <summary>The fetch session ID (v7+)</summary>
    public int SessionId { get; init; }

    /// <summary>The response topics.</summary>
    public required List<FetchableTopicResponse> Responses { get; init; }

    /// <summary>
    /// Broker endpoint information for direct connections (v16+ tagged field).
    /// Allows clients to connect directly to partition leaders.
    /// </summary>
    public List<NodeEndpoint>? NodeEndpoints { get; set; }

    /// <summary>
    /// Read a Fetch response the way a client receives it (#236). <paramref name="body"/> is
    /// everything after the correlation id. Non-flexible versions only (v0-11): the Kafka wire
    /// client sends v4. The record sets are returned as received, still encoded as record
    /// batches.
    /// </summary>
    public static FetchResponse ReadFrom(ReadOnlySpan<byte> body, short apiVersion, int correlationId)
    {
        if (apiVersion >= 12)
        {
            throw new NotSupportedException($"Reading a flexible Fetch response (v{apiVersion}) is not implemented.");
        }

        var reader = new KafkaProtocolReader(body.ToArray());
        var throttleTimeMs = apiVersion >= 1 ? reader.ReadInt32() : 0;
        var errorCode = apiVersion >= 7 ? (ErrorCode)reader.ReadInt16() : ErrorCode.None;
        var sessionId = apiVersion >= 7 ? reader.ReadInt32() : 0;

        var topicCount = reader.ReadInt32();
        var responses = new List<FetchableTopicResponse>(Math.Max(0, topicCount));
        for (var t = 0; t < topicCount; t++)
        {
            var topic = reader.ReadString();
            var partitionCount = reader.ReadInt32();
            var partitions = new List<PartitionResponse>(Math.Max(0, partitionCount));
            for (var p = 0; p < partitionCount; p++)
            {
                var partition = reader.ReadInt32();
                var partitionError = (ErrorCode)reader.ReadInt16();
                var highWatermark = reader.ReadInt64();
                var lastStableOffset = apiVersion >= 4 ? reader.ReadInt64() : -1;
                var logStartOffset = apiVersion >= 5 ? reader.ReadInt64() : -1;
                if (apiVersion >= 4)
                {
                    // AbortedTransactions: nullable [producer_id int64, first_offset int64]
                    var aborted = reader.ReadInt32();
                    for (var a = 0; a < aborted; a++)
                    {
                        reader.ReadInt64();
                        reader.ReadInt64();
                    }
                }
                var preferredReadReplica = apiVersion >= 11 ? reader.ReadInt32() : -1;
                var records = reader.ReadBytes();
                partitions.Add(new PartitionResponse
                {
                    Partition = partition,
                    ErrorCode = partitionError,
                    HighWatermark = highWatermark,
                    LastStableOffset = lastStableOffset,
                    LogStartOffset = logStartOffset,
                    PreferredReadReplica = preferredReadReplica,
                    RecordSet = records ?? [],
                });
            }
            responses.Add(new FetchableTopicResponse { Topic = topic, Partitions = partitions });
        }

        return new FetchResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            ThrottleTimeMs = throttleTimeMs,
            ErrorCode = errorCode,
            SessionId = sessionId,
            Responses = responses,
        };
    }

    /// <summary>A topic and its outcome, as the response carries it.</summary>
    public sealed class FetchableTopicResponse
    {
        /// <summary>Topic name (v0-12)</summary>
        public string? Topic { get; init; }
        /// <summary>Topic ID (v13+)</summary>
        public Guid TopicId { get; init; }

        /// <summary>The topic partitions.</summary>
        public required List<PartitionResponse> Partitions { get; init; }
    }

    /// <summary>A partition and its outcome, as the response carries it.</summary>
    public sealed class PartitionResponse
    {
        /// <summary>The topic partitions.</summary>
        public required int Partition { get; init; }

        /// <summary>The error code, or 0 if there was no error.</summary>
        public required ErrorCode ErrorCode { get; init; }

        /// <summary>The current high water mark.</summary>
        public required long HighWatermark { get; init; }
        /// <summary>Last stable offset for transactional reads (v4+)</summary>
        public long LastStableOffset { get; init; } = -1;
        /// <summary>Log start offset (v5+)</summary>
        public long LogStartOffset { get; init; } = -1;
        /// <summary>Preferred read replica for follower fetching (v11+)</summary>
        public int PreferredReadReplica { get; init; } = -1;
        // ReadOnlyMemory, not byte[]: the fetch handler serves the record set straight from the
        // storage read without a defensive ToArray copy per partition (#78).
        /// <summary>The record batches.</summary>
        public required ReadOnlyMemory<byte> RecordSet { get; init; }

        /// <summary>
        /// Diverging epoch information for truncation detection (v12+ tagged field, tag 0).
        /// Sent when follower needs to truncate its log due to leader change.
        /// </summary>
        public EpochEndOffset? DivergingEpoch { get; init; }

        /// <summary>
        /// Current leader information for this partition (v12+ tagged field, tag 1).
        /// Allows clients to refresh metadata more efficiently.
        /// </summary>
        public FetchLeaderInfo? CurrentLeader { get; init; }

        /// <summary>
        /// Snapshot ID reference for KRaft (v12+ tagged field, tag 2).
        /// Points to a snapshot for log recovery.
        /// </summary>
        public SnapshotIdInfo? SnapshotId { get; init; }
    }

    /// <summary>
    /// Epoch and end offset for diverging epoch detection.
    /// </summary>
    public sealed class EpochEndOffset
    {
        /// <summary>The epoch of the diverging point.</summary>
        public required int Epoch { get; init; }
        /// <summary>The end offset of the diverging epoch.</summary>
        public required long EndOffset { get; init; }
    }

    /// <summary>
    /// Current leader information in FetchResponse.
    /// </summary>
    public sealed class FetchLeaderInfo
    {
        /// <summary>The ID of the current leader, or -1 if unknown.</summary>
        public required int LeaderId { get; init; }
        /// <summary>The latest known leader epoch.</summary>
        public required int LeaderEpoch { get; init; }
    }

    /// <summary>
    /// Snapshot ID for KRaft log recovery.
    /// </summary>
    public sealed class SnapshotIdInfo
    {
        /// <summary>The epoch of the snapshot.</summary>
        public required long EndOffset { get; init; }
        /// <summary>The end offset of the snapshot.</summary>
        public required int Epoch { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        // Version 12+ uses flexible format (compact strings/arrays, tagged fields)
        bool isFlexible = ApiVersion >= 12;
        // Version 13+ uses TopicId instead of topic name
        bool usesTopicId = ApiVersion >= 13;

        // Response header
        writer.WriteInt32(CorrelationId);

        // Response header tagged fields (v12+)
        if (isFlexible)
        {
            writer.WriteVarInt(0); // No header tagged fields
        }

        // Response body
        writer.WriteInt32(ThrottleTimeMs);

        // ErrorCode (v7+)
        if (ApiVersion >= 7)
        {
            writer.WriteInt16((short)ErrorCode);
        }

        // SessionId (v7+)
        if (ApiVersion >= 7)
        {
            writer.WriteInt32(SessionId);
        }

        // Responses array
        if (isFlexible)
        {
            // Compact array: write length+1 as varint
            writer.WriteVarInt(Responses.Count + 1);
        }
        else
        {
            writer.WriteInt32(Responses.Count);
        }

        foreach (var topicResponse in Responses)
        {
            if (usesTopicId)
            {
                writer.WriteUuid(topicResponse.TopicId);
            }
            else if (isFlexible)
            {
                writer.WriteCompactString(topicResponse.Topic);
            }
            else
            {
                writer.WriteString(topicResponse.Topic);
            }

            // Partitions array
            if (isFlexible)
            {
                writer.WriteVarInt(topicResponse.Partitions.Count + 1);
            }
            else
            {
                writer.WriteInt32(topicResponse.Partitions.Count);
            }

            foreach (var partition in topicResponse.Partitions)
            {
                writer.WriteInt32(partition.Partition);
                writer.WriteInt16((short)partition.ErrorCode);
                writer.WriteInt64(partition.HighWatermark);

                // LastStableOffset (v4+)
                if (ApiVersion >= 4)
                {
                    writer.WriteInt64(partition.LastStableOffset);
                }

                // LogStartOffset (v5+)
                if (ApiVersion >= 5)
                {
                    writer.WriteInt64(partition.LogStartOffset);
                }

                // AbortedTransactions (v4+) - empty array
                if (ApiVersion >= 4)
                {
                    if (isFlexible)
                    {
                        writer.WriteVarInt(1); // Empty compact nullable array (length+1=1 means 0 elements)
                    }
                    else
                    {
                        writer.WriteInt32(0); // Empty array
                    }
                }

                // PreferredReadReplica (v11+)
                if (ApiVersion >= 11)
                {
                    writer.WriteInt32(partition.PreferredReadReplica);
                }

                // Records field - in flexible versions uses compact bytes (varint length), otherwise int32
                if (isFlexible)
                {
                    writer.WriteVarInt(partition.RecordSet.Length + 1); // +1 for compact bytes encoding
                }
                else
                {
                    writer.WriteInt32(partition.RecordSet.Length);
                }
                writer.WriteRaw(partition.RecordSet.Span);

                // Partition tagged fields (v12+)
                // Tags: 0=DivergingEpoch, 1=CurrentLeader, 2=SnapshotId
                if (isFlexible)
                {
                    var partTagCount = 0;
                    if (partition.DivergingEpoch != null) partTagCount++;
                    if (partition.CurrentLeader != null) partTagCount++;
                    if (partition.SnapshotId != null) partTagCount++;

                    writer.WriteVarInt(partTagCount);

                    // Tag 0: DivergingEpoch
                    if (partition.DivergingEpoch != null)
                    {
                        writer.WriteVarInt(0); // Tag 0
                        using var epochWriter = new KafkaProtocolWriter(16);
                        epochWriter.WriteInt32(partition.DivergingEpoch.Epoch);
                        epochWriter.WriteInt64(partition.DivergingEpoch.EndOffset);
                        epochWriter.WriteVarInt(0); // No nested tagged fields
                        var epochData = epochWriter.WrittenSpan;
                        writer.WriteVarInt(epochData.Length);
                        writer.WriteRaw(epochData);
                    }

                    // Tag 1: CurrentLeader
                    if (partition.CurrentLeader != null)
                    {
                        writer.WriteVarInt(1); // Tag 1
                        using var leaderWriter = new KafkaProtocolWriter(16);
                        leaderWriter.WriteInt32(partition.CurrentLeader.LeaderId);
                        leaderWriter.WriteInt32(partition.CurrentLeader.LeaderEpoch);
                        leaderWriter.WriteVarInt(0); // No nested tagged fields
                        var leaderData = leaderWriter.WrittenSpan;
                        writer.WriteVarInt(leaderData.Length);
                        writer.WriteRaw(leaderData);
                    }

                    // Tag 2: SnapshotId
                    if (partition.SnapshotId != null)
                    {
                        writer.WriteVarInt(2); // Tag 2
                        using var snapWriter = new KafkaProtocolWriter(16);
                        snapWriter.WriteInt64(partition.SnapshotId.EndOffset);
                        snapWriter.WriteInt32(partition.SnapshotId.Epoch);
                        snapWriter.WriteVarInt(0); // No nested tagged fields
                        var snapData = snapWriter.WrittenSpan;
                        writer.WriteVarInt(snapData.Length);
                        writer.WriteRaw(snapData);
                    }
                }
            }

            // Topic tagged fields (v12+)
            if (isFlexible)
            {
                writer.WriteVarInt(0); // No tagged fields
            }
        }

        // Response body tagged fields (v12+)
        // Tag 0 = NodeEndpoints (v16+)
        if (isFlexible)
        {
            if (ApiVersion >= 16 && NodeEndpoints is { Count: > 0 })
            {
                // Write tag 0 = NodeEndpoints
                writer.WriteVarInt(1); // 1 tagged field
                writer.WriteVarInt(0); // Tag 0

                // Calculate field size for NodeEndpoints
                // Size = varint(count+1) + each endpoint
                using var sizeWriter = new KafkaProtocolWriter(256);
                sizeWriter.WriteVarInt(NodeEndpoints.Count + 1);
                foreach (var endpoint in NodeEndpoints)
                {
                    sizeWriter.WriteInt32(endpoint.NodeId);
                    sizeWriter.WriteCompactString(endpoint.Host);
                    sizeWriter.WriteInt32(endpoint.Port);
                    sizeWriter.WriteCompactString(endpoint.Rack); // Nullable compact string
                    sizeWriter.WriteVarInt(0); // No endpoint tagged fields
                }
                var nodeEndpointsData = sizeWriter.WrittenSpan;
                writer.WriteVarInt(nodeEndpointsData.Length);
                writer.WriteRaw(nodeEndpointsData);
            }
            else
            {
                writer.WriteVarInt(0); // No tagged fields
            }
        }
    }
}

/// <summary>
/// Broker endpoint information for NodeEndpoints tagged field.
/// Used in FetchResponse v16+ and ProduceResponse v10+.
/// </summary>
public sealed class NodeEndpoint
{
    /// <summary>The broker ID</summary>
    public required int NodeId { get; init; }
    /// <summary>The broker hostname</summary>
    public required string Host { get; init; }
    /// <summary>The broker port</summary>
    public required int Port { get; init; }
    /// <summary>The broker rack (optional)</summary>
    public string? Rack { get; init; }
}
