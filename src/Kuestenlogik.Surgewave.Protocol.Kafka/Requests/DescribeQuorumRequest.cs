namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka DescribeQuorum request (API Key 55, v0-1).
/// Describes the current quorum for KRaft.
/// </summary>
public sealed class DescribeQuorumRequest : KafkaRequest
{
    /// <summary>The topics to describe.</summary>
    public required List<TopicData> Topics { get; init; }

    /// <summary>A topic, as the request carries it.</summary>
    public sealed class TopicData
    {
        /// <summary>The topic name.</summary>
        public required string TopicName { get; init; }

        /// <summary>The partitions.</summary>
        public required List<PartitionData> Partitions { get; init; }
    }

    /// <summary>A partition, as the request carries it.</summary>
    public sealed class PartitionData
    {
        /// <summary>The partition index.</summary>
        public required int PartitionIndex { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        // v0+ is flexible
        WriteHeader(writer);

        writer.WriteVarInt(Topics.Count + 1);
        foreach (var topic in Topics)
        {
            writer.WriteCompactString(topic.TopicName);

            writer.WriteVarInt(topic.Partitions.Count + 1);
            foreach (var partition in topic.Partitions)
            {
                writer.WriteInt32(partition.PartitionIndex);
                writer.WriteVarInt(0); // Partition tagged fields
            }

            writer.WriteVarInt(0); // Topic tagged fields
        }

        writer.WriteVarInt(0); // Body tagged fields
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static DescribeQuorumRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        var topicCount = reader.ReadVarInt() - 1;
        var topics = new List<TopicData>(topicCount);

        for (int i = 0; i < topicCount; i++)
        {
            var topicName = reader.ReadCompactString() ?? "";

            var partitionCount = reader.ReadVarInt() - 1;
            var partitions = new List<PartitionData>(partitionCount);

            for (int j = 0; j < partitionCount; j++)
            {
                partitions.Add(new PartitionData
                {
                    PartitionIndex = reader.ReadInt32()
                });
                reader.SkipTaggedFields();
            }

            reader.SkipTaggedFields();

            topics.Add(new TopicData
            {
                TopicName = topicName,
                Partitions = partitions
            });
        }

        reader.SkipTaggedFields();

        return new DescribeQuorumRequest
        {
            ApiKey = ApiKey.DescribeQuorum,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            Topics = topics
        };
    }
}

/// <summary>
/// Kafka DescribeQuorum response (API Key 55, v0-1).
/// </summary>
public sealed class DescribeQuorumResponse : KafkaResponse
{
    /// <summary>The top-level error code.</summary>
    public ErrorCode ErrorCode { get; init; }

    /// <summary>What went wrong, null where nothing did (v2+).</summary>
    public string? ErrorMessage { get; init; }

    /// <summary>The topics.</summary>
    public required List<TopicData> Topics { get; init; }

    /// <summary>The voters of the quorum with the endpoints they are reached at (v2+).</summary>
    public List<Node> Nodes { get; init; } = [];

    /// <summary>A node, as the response carries it.</summary>
    public sealed class Node
    {
        /// <summary>The node.</summary>
        public required int NodeId { get; init; }

        /// <summary>The endpoints of the node.</summary>
        public required List<Listener> Listeners { get; init; }
    }

    /// <summary>A listener, as the response carries it.</summary>
    public sealed class Listener
    {
        /// <summary>The name of the endpoint.</summary>
        public required string Name { get; init; }

        /// <summary>The host.</summary>
        public required string Host { get; init; }

        /// <summary>The port.</summary>
        public ushort Port { get; init; }
    }

    /// <summary>A topic, as the response carries it.</summary>
    public sealed class TopicData
    {
        /// <summary>The topic name.</summary>
        public required string TopicName { get; init; }

        /// <summary>The partitions.</summary>
        public required List<PartitionData> Partitions { get; init; }
    }

    /// <summary>A partition, as the response carries it.</summary>
    public sealed class PartitionData
    {
        /// <summary>The partition index.</summary>
        public required int PartitionIndex { get; init; }

        /// <summary>The error code for this partition.</summary>
        public ErrorCode ErrorCode { get; init; }

        /// <summary>What went wrong, null where nothing did (v2+).</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The ID of the leader, or -1 if there is no leader.</summary>
        public int LeaderId { get; init; }

        /// <summary>The epoch of the leader.</summary>
        public int LeaderEpoch { get; init; }

        /// <summary>The latest known high watermark.</summary>
        public long HighWatermark { get; init; }

        /// <summary>The current voters.</summary>
        public required List<ReplicaState> CurrentVoters { get; init; }

        /// <summary>The current observers.</summary>
        public required List<ReplicaState> Observers { get; init; }
    }

    /// <summary>A replica state, as the response carries it.</summary>
    public sealed class ReplicaState
    {
        /// <summary>The replica ID.</summary>
        public required int ReplicaId { get; init; }

        /// <summary>
        /// The directory of the replica (v2+). The zero id where the node has none, as Kafka reports a voter of a
        /// static quorum.
        /// </summary>
        public Guid ReplicaDirectoryId { get; init; }

        /// <summary>The last known log end offset of this replica.</summary>
        public long LogEndOffset { get; init; }

        /// <summary>
        /// The last known leader wall clock time time when a follower fetched from the leader.
        /// This is only populated for v1+. In v0, this is -1.
        /// </summary>
        public long LastFetchTimestamp { get; init; } = -1;

        /// <summary>
        /// The leader wall clock append time of the offset for which the follower made the most recent fetch request.
        /// This is only populated for v1+. In v0, this is -1.
        /// </summary>
        public long LastCaughtUpTimestamp { get; init; } = -1;
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        writer.WriteInt32(CorrelationId);
        writer.WriteVarInt(0); // Response header tagged fields

        writer.WriteInt16((short)ErrorCode);
        if (ApiVersion >= 2)
            writer.WriteCompactString(ErrorMessage);

        writer.WriteVarInt(Topics.Count + 1);
        foreach (var topic in Topics)
        {
            writer.WriteCompactString(topic.TopicName);

            writer.WriteVarInt(topic.Partitions.Count + 1);
            foreach (var partition in topic.Partitions)
            {
                writer.WriteInt32(partition.PartitionIndex);
                writer.WriteInt16((short)partition.ErrorCode);
                if (ApiVersion >= 2)
                    writer.WriteCompactString(partition.ErrorMessage);
                writer.WriteInt32(partition.LeaderId);
                writer.WriteInt32(partition.LeaderEpoch);
                writer.WriteInt64(partition.HighWatermark);

                writer.WriteVarInt(partition.CurrentVoters.Count + 1);
                foreach (var voter in partition.CurrentVoters)
                {
                    writer.WriteInt32(voter.ReplicaId);
                    if (ApiVersion >= 2)
                        writer.WriteUuid(voter.ReplicaDirectoryId);
                    writer.WriteInt64(voter.LogEndOffset);
                    if (ApiVersion >= 1)
                    {
                        writer.WriteInt64(voter.LastFetchTimestamp);
                        writer.WriteInt64(voter.LastCaughtUpTimestamp);
                    }
                    writer.WriteVarInt(0); // Voter tagged fields
                }

                writer.WriteVarInt(partition.Observers.Count + 1);
                foreach (var observer in partition.Observers)
                {
                    writer.WriteInt32(observer.ReplicaId);
                    if (ApiVersion >= 2)
                        writer.WriteUuid(observer.ReplicaDirectoryId);
                    writer.WriteInt64(observer.LogEndOffset);
                    if (ApiVersion >= 1)
                    {
                        writer.WriteInt64(observer.LastFetchTimestamp);
                        writer.WriteInt64(observer.LastCaughtUpTimestamp);
                    }
                    writer.WriteVarInt(0); // Observer tagged fields
                }

                writer.WriteVarInt(0); // Partition tagged fields
            }

            writer.WriteVarInt(0); // Topic tagged fields
        }

        if (ApiVersion >= 2)
        {
            writer.WriteVarInt(Nodes.Count + 1);
            foreach (var node in Nodes)
            {
                writer.WriteInt32(node.NodeId);
                writer.WriteVarInt(node.Listeners.Count + 1);
                foreach (var listener in node.Listeners)
                {
                    writer.WriteCompactString(listener.Name);
                    writer.WriteCompactString(listener.Host);
                    writer.WriteInt16(unchecked((short)listener.Port));
                    writer.WriteVarInt(0); // Listener tagged fields
                }

                writer.WriteVarInt(0); // Node tagged fields
            }
        }

        writer.WriteVarInt(0); // Body tagged fields
    }

    /// <summary>Reads the body of the response in the given version.</summary>
    public static DescribeQuorumResponse ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId)
    {
        reader.SkipTaggedFields(); // Response header tagged fields

        var errorCode = (ErrorCode)reader.ReadInt16();
        var errorMessage = apiVersion >= 2 ? reader.ReadCompactString() : null;

        var topicCount = reader.ReadVarInt() - 1;
        var topics = new List<TopicData>(topicCount);

        for (int i = 0; i < topicCount; i++)
        {
            var topicName = reader.ReadCompactString() ?? "";

            var partitionCount = reader.ReadVarInt() - 1;
            var partitions = new List<PartitionData>(partitionCount);

            for (int j = 0; j < partitionCount; j++)
            {
                var partitionIndex = reader.ReadInt32();
                var partErrorCode = (ErrorCode)reader.ReadInt16();
                var partErrorMessage = apiVersion >= 2 ? reader.ReadCompactString() : null;
                var leaderId = reader.ReadInt32();
                var leaderEpoch = reader.ReadInt32();
                var highWatermark = reader.ReadInt64();

                var voterCount = reader.ReadVarInt() - 1;
                var currentVoters = new List<ReplicaState>(voterCount);
                for (int k = 0; k < voterCount; k++)
                {
                    var state = new ReplicaState
                    {
                        ReplicaId = reader.ReadInt32(),
                        ReplicaDirectoryId = apiVersion >= 2 ? reader.ReadUuid() : Guid.Empty,
                        LogEndOffset = reader.ReadInt64(),
                        LastFetchTimestamp = apiVersion >= 1 ? reader.ReadInt64() : -1,
                        LastCaughtUpTimestamp = apiVersion >= 1 ? reader.ReadInt64() : -1
                    };
                    reader.SkipTaggedFields();
                    currentVoters.Add(state);
                }

                var observerCount = reader.ReadVarInt() - 1;
                var observers = new List<ReplicaState>(observerCount);
                for (int k = 0; k < observerCount; k++)
                {
                    var state = new ReplicaState
                    {
                        ReplicaId = reader.ReadInt32(),
                        ReplicaDirectoryId = apiVersion >= 2 ? reader.ReadUuid() : Guid.Empty,
                        LogEndOffset = reader.ReadInt64(),
                        LastFetchTimestamp = apiVersion >= 1 ? reader.ReadInt64() : -1,
                        LastCaughtUpTimestamp = apiVersion >= 1 ? reader.ReadInt64() : -1
                    };
                    reader.SkipTaggedFields();
                    observers.Add(state);
                }

                reader.SkipTaggedFields();

                partitions.Add(new PartitionData
                {
                    PartitionIndex = partitionIndex,
                    ErrorCode = partErrorCode,
                    ErrorMessage = partErrorMessage,
                    LeaderId = leaderId,
                    LeaderEpoch = leaderEpoch,
                    HighWatermark = highWatermark,
                    CurrentVoters = currentVoters,
                    Observers = observers
                });
            }

            reader.SkipTaggedFields();

            topics.Add(new TopicData
            {
                TopicName = topicName,
                Partitions = partitions
            });
        }

        var nodes = new List<Node>();
        if (apiVersion >= 2)
        {
            var nodeCount = reader.ReadVarInt() - 1;
            for (int i = 0; i < nodeCount; i++)
            {
                var nodeId = reader.ReadInt32();
                var listenerCount = reader.ReadVarInt() - 1;
                var listeners = new List<Listener>(listenerCount);
                for (int j = 0; j < listenerCount; j++)
                {
                    var name = reader.ReadCompactString() ?? "";
                    var host = reader.ReadCompactString() ?? "";
                    var port = unchecked((ushort)reader.ReadInt16());
                    reader.SkipTaggedFields();
                    listeners.Add(new Listener { Name = name, Host = host, Port = port });
                }

                reader.SkipTaggedFields();
                nodes.Add(new Node { NodeId = nodeId, Listeners = listeners });
            }
        }

        reader.SkipTaggedFields();

        return new DescribeQuorumResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            ErrorCode = errorCode,
            ErrorMessage = errorMessage,
            Topics = topics,
            Nodes = nodes
        };
    }
}
