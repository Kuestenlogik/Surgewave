namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// The description of a streams topology (KIP-1331): its processing nodes and how they are connected. A member hands it
/// in with StreamsGroupTopologyDescriptionUpdate, and StreamsGroupDescribe v1 gives it out.
/// </summary>
public sealed class StreamsTopologyDescriptionData
{
    /// <summary>The subtopologies of the topology.</summary>
    public required List<Subtopology> Subtopologies { get; init; }

    /// <summary>The global state stores of the topology.</summary>
    public required List<GlobalStore> GlobalStores { get; init; }

    /// <summary>A subtopology of the described topology.</summary>
    public sealed class Subtopology
    {
        /// <summary>The subtopology identifier, unique within the topology.</summary>
        public required string SubtopologyId { get; init; }

        /// <summary>The processing nodes of the subtopology.</summary>
        public required List<Node> Nodes { get; init; }
    }

    /// <summary>A node of the described topology.</summary>
    public sealed class Node
    {
        /// <summary>The name of the node, e.g. KSTREAM-SOURCE-0000000000.</summary>
        public required string Name { get; init; }

        /// <summary>1 for a source, 2 for a processor, 3 for a sink.</summary>
        public sbyte NodeType { get; init; }

        /// <summary>The topics a source reads; empty where they are decided at run time.</summary>
        public required List<string> SourceTopics { get; init; }

        /// <summary>The topic a sink writes to; null where it is decided at run time.</summary>
        public string? SinkTopic { get; init; }

        /// <summary>The state stores of a processor.</summary>
        public required List<string> Stores { get; init; }

        /// <summary>The nodes that follow.</summary>
        public required List<string> Successors { get; init; }
    }

    /// <summary>A global store of the described topology.</summary>
    public sealed class GlobalStore
    {
        /// <summary>The node that feeds the store.</summary>
        public required Node Source { get; init; }

        /// <summary>The node that fills it.</summary>
        public required Node Processor { get; init; }
    }

    internal void WriteTo(KafkaProtocolWriter writer)
    {
        writer.WriteVarInt(Subtopologies.Count + 1);
        foreach (var subtopology in Subtopologies)
        {
            writer.WriteCompactString(subtopology.SubtopologyId);
            writer.WriteVarInt(subtopology.Nodes.Count + 1);
            foreach (var node in subtopology.Nodes)
                WriteNode(writer, node);
            writer.WriteVarInt(0); // Subtopology tagged fields
        }

        writer.WriteVarInt(GlobalStores.Count + 1);
        foreach (var store in GlobalStores)
        {
            WriteNode(writer, store.Source);
            WriteNode(writer, store.Processor);
            writer.WriteVarInt(0); // Global store tagged fields
        }
        writer.WriteVarInt(0); // Description tagged fields
    }

    internal static StreamsTopologyDescriptionData ReadFrom(KafkaProtocolReader reader)
    {
        var subtopologies = ReadList(reader, r =>
        {
            var id = r.ReadCompactString() ?? "";
            var nodes = ReadList(r, ReadNode);
            r.SkipTaggedFields();
            return new Subtopology { SubtopologyId = id, Nodes = nodes };
        });
        var globalStores = ReadList(reader, r =>
        {
            var source = ReadNode(r);
            var processor = ReadNode(r);
            r.SkipTaggedFields();
            return new GlobalStore { Source = source, Processor = processor };
        });
        reader.SkipTaggedFields();
        return new StreamsTopologyDescriptionData { Subtopologies = subtopologies, GlobalStores = globalStores };
    }

    private static void WriteNode(KafkaProtocolWriter writer, Node node)
    {
        writer.WriteCompactString(node.Name);
        writer.WriteInt8(node.NodeType);
        WriteStrings(writer, node.SourceTopics);
        writer.WriteCompactString(node.SinkTopic);
        WriteStrings(writer, node.Stores);
        WriteStrings(writer, node.Successors);
        writer.WriteVarInt(0); // Node tagged fields
    }

    private static Node ReadNode(KafkaProtocolReader reader)
    {
        var node = new Node
        {
            Name = reader.ReadCompactString() ?? "",
            NodeType = reader.ReadInt8(),
            SourceTopics = ReadList(reader, r => r.ReadCompactString() ?? ""),
            SinkTopic = reader.ReadCompactString(),
            Stores = ReadList(reader, r => r.ReadCompactString() ?? ""),
            Successors = ReadList(reader, r => r.ReadCompactString() ?? ""),
        };
        reader.SkipTaggedFields();
        return node;
    }

    private static void WriteStrings(KafkaProtocolWriter writer, List<string> values)
    {
        writer.WriteVarInt(values.Count + 1);
        foreach (var value in values)
            writer.WriteCompactString(value);
    }

    // The count comes from the client: the list grows as the entries are read rather than taking its word for it.
    private static List<T> ReadList<T>(KafkaProtocolReader reader, Func<KafkaProtocolReader, T> read)
    {
        var count = reader.ReadVarInt() - 1;
        var list = new List<T>();
        for (var i = 0; i < count; i++)
            list.Add(read(reader));
        return list;
    }
}

/// <summary>
/// Kafka StreamsGroupTopologyDescriptionUpdate request (API Key 93, v0). KIP-1331: a member hands in the description of
/// its topology, after a heartbeat response asked for it.
/// </summary>
public sealed class StreamsGroupTopologyDescriptionUpdateRequest : KafkaRequest
{
    /// <summary>The group.</summary>
    public required string GroupId { get; init; }

    /// <summary>The member that sends it.</summary>
    public required string MemberId { get; init; }

    /// <summary>The epoch of the topology described.</summary>
    public int TopologyEpoch { get; init; }

    /// <summary>The description.</summary>
    public required StreamsTopologyDescriptionData TopologyDescription { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        WriteHeader(writer);
        writer.WriteCompactString(GroupId);
        writer.WriteCompactString(MemberId);
        writer.WriteInt32(TopologyEpoch);
        TopologyDescription.WriteTo(writer);
        writer.WriteVarInt(0); // Body tagged fields
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static StreamsGroupTopologyDescriptionUpdateRequest ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId, string clientId)
    {
        var request = new StreamsGroupTopologyDescriptionUpdateRequest
        {
            ApiKey = ApiKey.StreamsGroupTopologyDescriptionUpdate,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            GroupId = reader.ReadCompactString() ?? "",
            MemberId = reader.ReadCompactString() ?? "",
            TopologyEpoch = reader.ReadInt32(),
            TopologyDescription = StreamsTopologyDescriptionData.ReadFrom(reader),
        };
        reader.SkipTaggedFields();
        return request;
    }
}

/// <summary>Kafka StreamsGroupTopologyDescriptionUpdate response (API Key 93, v0).</summary>
public sealed class StreamsGroupTopologyDescriptionUpdateResponse : KafkaResponse
{
    /// <summary>Duration in milliseconds for which the request was throttled.</summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The top-level error code, or 0 if there was no error.</summary>
    public ErrorCode ErrorCode { get; init; }

    /// <summary>The top-level error message, or null if there was no error.</summary>
    public string? ErrorMessage { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        writer.WriteInt32(CorrelationId);
        writer.WriteVarInt(0); // Response header tagged fields
        writer.WriteInt32(ThrottleTimeMs);
        writer.WriteInt16((short)ErrorCode);
        writer.WriteCompactString(ErrorMessage);
        writer.WriteVarInt(0); // Body tagged fields
    }

    /// <summary>Reads the body of the response in the given version.</summary>
    public static StreamsGroupTopologyDescriptionUpdateResponse ReadFrom(KafkaProtocolReader reader, short apiVersion, int correlationId)
    {
        reader.SkipTaggedFields(); // Response header tagged fields
        var response = new StreamsGroupTopologyDescriptionUpdateResponse
        {
            CorrelationId = correlationId,
            ApiVersion = apiVersion,
            ThrottleTimeMs = reader.ReadInt32(),
            ErrorCode = (ErrorCode)reader.ReadInt16(),
            ErrorMessage = reader.ReadCompactString(),
        };
        reader.SkipTaggedFields();
        return response;
    }
}
