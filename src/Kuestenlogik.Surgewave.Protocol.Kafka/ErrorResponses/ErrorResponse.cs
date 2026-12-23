using System.Globalization;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// The answer to a request that failed in its handler (#288): the response of the request's API and version with an
/// error code wherever the API has one for the whole request, or, where it has none, for each topic, partition, group
/// or resource the request names. What Kafka's <c>AbstractRequest.getErrorResponse</c> builds by hand for each API is
/// derived here from the message layouts; <see cref="Sources"/> says which part of a request a part of the response
/// speaks of, where their names differ.
/// </summary>
internal sealed class ErrorResponse : KafkaResponse
{
    /// <summary>What Kafka's own broker says with UNKNOWN_SERVER_ERROR. What went wrong is in the broker's log.</summary>
    private const string UnknownMessage = "The server experienced an unexpected error when processing the request.";

    private const string TimeoutMessage = "The request timed out.";

    /// <summary>
    /// Where the elements of a response's array, or the value of a field in them, come from, when it is not the
    /// request's field of the same name. A dot steps into the elements of an array.
    /// </summary>
    private static readonly Dictionary<(ApiKey Api, string Field), string[]> Sources = new()
    {
        [(ApiKey.Produce, "Responses")] = ["TopicData"],
        [(ApiKey.Produce, "PartitionResponses")] = ["PartitionData"],
        [(ApiKey.Fetch, "Responses")] = ["Topics"],
        [(ApiKey.Fetch, "PartitionIndex")] = ["Partition"],
        [(ApiKey.OffsetFetch, "Partitions")] = ["PartitionIndexes"],
        [(ApiKey.FindCoordinator, "Coordinators")] = ["CoordinatorKeys"],
        [(ApiKey.DeleteTopics, "Responses")] = ["Topics", "TopicNames"],
        [(ApiKey.AddPartitionsToTxn, "ResultsByTopicV3AndBelow")] = ["V3AndBelowTopics"],
        [(ApiKey.AddPartitionsToTxn, "ResultsByPartition")] = ["Partitions"],
        [(ApiKey.WriteTxnMarkers, "Partitions")] = ["PartitionIndexes"],
        [(ApiKey.CreateAcls, "Results")] = ["Creations"],
        [(ApiKey.DeleteAcls, "FilterResults")] = ["Filters"],
        [(ApiKey.DescribeConfigs, "Results")] = ["Resources"],
        [(ApiKey.AlterConfigs, "Responses")] = ["Resources"],
        [(ApiKey.IncrementalAlterConfigs, "Responses")] = ["Resources"],
        [(ApiKey.AlterReplicaLogDirs, "Results")] = ["Dirs.Topics"],
        [(ApiKey.AlterReplicaLogDirs, "TopicName")] = ["Name"],
        [(ApiKey.CreatePartitions, "Results")] = ["Topics"],
        [(ApiKey.DeleteGroups, "Results")] = ["GroupsNames"],
        [(ApiKey.ElectLeaders, "ReplicaElectionResults")] = ["TopicPartitions"],
        [(ApiKey.ElectLeaders, "PartitionResult")] = ["Partitions"],
        [(ApiKey.AlterUserScramCredentials, "Results")] = ["Deletions", "Upsertions"],
        [(ApiKey.AlterUserScramCredentials, "User")] = ["Name"],
        [(ApiKey.DescribeProducers, "Partitions")] = ["PartitionIndexes"],
        [(ApiKey.DescribeTransactions, "TransactionStates")] = ["TransactionalIds"],
        [(ApiKey.ConsumerGroupDescribe, "Groups")] = ["GroupIds"],
        [(ApiKey.ShareGroupDescribe, "Groups")] = ["GroupIds"],
        [(ApiKey.StreamsGroupDescribe, "Groups")] = ["GroupIds"],
        // Not an array of results: what a result is about.
        [(ApiKey.AlterClientQuotas, "Entity")] = ["Entity"],
    };

    private readonly byte[] _message;

    private ErrorResponse(byte[] message) => _message = message;

    public override void WriteTo(KafkaProtocolWriter writer) => writer.WriteRaw(_message);

    /// <summary>
    /// The error response to the request in <paramref name="frame"/>, or null when the client can only be told by
    /// closing the connection: the API or its version has no place for the error, the request names nothing it could
    /// be about, it expects no answer (a produce with acks=0), or <paramref name="exception"/> says that the broker
    /// is going away.
    /// </summary>
    /// <param name="request">The request that failed.</param>
    /// <param name="frame">The request with its header, without its size.</param>
    /// <param name="size">The size of the request, in bytes.</param>
    /// <param name="exception">What went wrong.</param>
    public static ErrorResponse? For(KafkaRequest request, byte[] frame, int size, Exception exception)
    {
        // A login that failed for a fault of the broker's is not to be read as an answer to the credentials, and what
        // a stopping broker throws is no answer to the request: the client tries another connection, or broker.
        if (request.ApiKey is ApiKey.SaslHandshake or ApiKey.SaslAuthenticate || exception is OperationCanceledException or ObjectDisposedException)
            return null;
        if (request is Requests.ProduceRequest { RequiredAcks: 0 })
            return null;
        // Version 1 is taken as a Surgewave broker before v0.4.0 lays it out, which is not Kafka's layout.
        if (request.ApiKey == ApiKey.WriteTxnMarkers && request.ApiVersion < 2)
            return null;

        var version = request.ApiVersion;
        if (MessageLayouts.Of(request.ApiKey) is not var (asked, answer) || !asked.Versions.Contains(version) || !answer.Versions.Contains(version))
            return null;

        var (code, message) = exception switch
        {
            TimeoutException => (ErrorCode.RequestTimedOut, TimeoutMessage),
            RequestRefusedException refused => (refused.Code, refused.Message),
            _ => (ErrorCode.Unknown, UnknownMessage),
        };
        var reader = new LayoutReader(new KafkaProtocolReader(frame, size), version, asked.Flexible.Contains(version));
        reader.SkipHeader();
        var values = reader.ReadStruct(asked.Fields);

        using var writer = new KafkaProtocolWriter();
        writer.WriteInt32(request.CorrelationId);
        var flexible = answer.Flexible.Contains(version);
        // The response header of ApiVersions never has tagged fields, so that every client can read it.
        if (flexible && request.ApiKey != ApiKey.ApiVersions)
            writer.WriteVarInt(0);

        var body = new Writer(writer, request.ApiKey, version, flexible, code, message);
        body.WriteStruct(answer.Fields, values, isError: true);
        return body.ErrorsWritten == 0
            ? null
            : new ErrorResponse(writer.ToArray()) { CorrelationId = request.CorrelationId, ApiVersion = version };
    }

    /// <summary>Reads a message into the values of its fields by name: long, string, Guid, a list or a structure's values.</summary>
    private sealed class LayoutReader(KafkaProtocolReader reader, short version, bool flexible)
    {
        public void SkipHeader()
        {
            reader.Skip(sizeof(short) + sizeof(short) + sizeof(int));
            reader.ReadString();
            if (flexible)
                reader.SkipTaggedFields();
        }

        public Dictionary<string, object?> ReadStruct(IReadOnlyList<FieldLayout> fields)
        {
            var values = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var field in fields)
            {
                if (field.Versions.Contains(version) && !(flexible && field.IsTagged))
                    values[field.Name] = ReadField(field);
            }

            // None of them says what the request is about.
            if (flexible)
                reader.SkipTaggedFields();
            return values;
        }

        private object? ReadField(FieldLayout field)
        {
            if (field.IsArray)
            {
                var count = flexible ? reader.ReadVarInt() - 1 : reader.ReadInt32();
                if (count < 0)
                    return null;
                var elements = new List<object?>();
                for (var i = 0; i < count; i++)
                    elements.Add(ReadValue(field));
                return elements;
            }

            return field.Type == "struct" && field.Nullable.Contains(version) && reader.ReadInt8() < 0 ? null : ReadValue(field);
        }

        private object? ReadValue(FieldLayout field)
        {
            switch (field.Type)
            {
                case "struct": return ReadStruct(field.Fields);
                case "int8": return (long)reader.ReadInt8();
                case "int16": return (long)reader.ReadInt16();
                case "uint16": return (long)(ushort)reader.ReadInt16();
                case "int32": return (long)reader.ReadInt32();
                case "uint32": return (long)reader.ReadUInt32();
                case "int64": return reader.ReadInt64();
                case "bool": return reader.ReadBoolean() ? 1L : 0L;
                case "uuid": return reader.ReadUuid();
                case "string": return flexible ? reader.ReadCompactString() : reader.ReadString();
                case "float64":
                    reader.Skip(sizeof(double));
                    return null;
                default:
                    // bytes and records: never repeated in a response, so not copied out of a request that can be large.
                    var length = flexible ? reader.ReadVarInt() - 1 : reader.ReadInt32();
                    if (length > 0)
                        reader.Skip(length);
                    return null;
            }
        }
    }

    private sealed class Writer(KafkaProtocolWriter writer, ApiKey api, short version, bool flexible, ErrorCode code, string message)
    {
        public int ErrorsWritten { get; private set; }

        /// <summary>
        /// Writes a structure of the response: a field takes the value the request has for it, and else its default.
        /// The error goes into the structure's own error code; where it has none, into those of its elements.
        /// </summary>
        public void WriteStruct(IReadOnlyList<FieldLayout> fields, Dictionary<string, object?>? asked, bool isError)
        {
            var hasOwnCode = isError && fields.Any(field => field.IsErrorCode(version));
            foreach (var field in fields)
            {
                if (!field.Versions.Contains(version) || (flexible && field.IsTagged))
                    continue;

                if (field.IsArray)
                {
                    var speaksOfTheRequest = Sources.TryGetValue((api, field.Name), out var sources) || field.ReportsErrors(version);
                    var elements = speaksOfTheRequest && !(hasOwnCode && field.ReportsErrors(version)) ? Elements(asked, sources ?? [field.Name]) : null;
                    WriteArray(field, elements, isError && !hasOwnCode);
                }
                else if (hasOwnCode && field.IsErrorCode(version))
                {
                    writer.WriteInt16((short)code);
                    ErrorsWritten++;
                }
                else if (hasOwnCode && field is { Name: "ErrorMessage", Type: "string" })
                {
                    WriteValue(field, message);
                }
                else
                {
                    WriteField(field, Asked(asked, field.Name));
                }
            }

            if (flexible)
                writer.WriteVarInt(0);
        }

        private object? Asked(Dictionary<string, object?>? asked, string field)
            => asked?.GetValueOrDefault(Sources.TryGetValue((api, field), out var sources) ? sources[0] : field);

        private static List<object?> Elements(Dictionary<string, object?>? asked, string[] sources)
        {
            var elements = new List<object?>();
            foreach (var source in sources)
            {
                IEnumerable<object?> level = [asked];
                foreach (var step in source.Split('.'))
                {
                    level = level.OfType<Dictionary<string, object?>>()
                        .SelectMany(values => values.GetValueOrDefault(step) as List<object?> ?? []);
                }
                elements.AddRange(level);
            }
            return elements;
        }

        private void WriteArray(FieldLayout field, List<object?>? elements, bool isError)
        {
            var count = elements?.Count ?? 0;
            if (flexible) writer.WriteVarInt(count + 1); else writer.WriteInt32(count);
            for (var i = 0; i < count; i++)
            {
                // A request that names a thing by a number or a string alone is answered with a structure about it: its
                // first field that is not the error is what was named.
                var asked = elements![i] as Dictionary<string, object?>
                    ?? new Dictionary<string, object?> { [field.Fields.First(f => !f.IsErrorCode(version) && f.Name != "ErrorMessage").Name] = elements[i] };
                WriteStruct(field.Fields, asked, isError);
            }
        }

        private void WriteField(FieldLayout field, object? value)
        {
            if (field.Type != "struct")
            {
                WriteValue(field, value ?? (field.Default == "null" ? null : field.Default));
            }
            else if (field.Nullable.Contains(version))
            {
                writer.WriteInt8(-1);
            }
            else
            {
                WriteStruct(field.Fields, asked: null, isError: false);
            }
        }

        private void WriteValue(FieldLayout field, object? value)
        {
            switch (field.Type)
            {
                case "int8": writer.WriteInt8((sbyte)Number(value)); break;
                case "int16" or "uint16": writer.WriteInt16((short)Number(value)); break;
                case "int32": writer.WriteInt32((int)Number(value)); break;
                case "uint32": writer.WriteUInt32((uint)Number(value)); break;
                case "int64": writer.WriteInt64(Number(value)); break;
                case "bool": writer.WriteBoolean(value is "true" or not (null or "false" or 0L)); break;
                case "float64": writer.WriteFloat64(0); break;
                case "uuid": writer.WriteUuid(value is Guid id ? id : Guid.Empty); break;
                case "string":
                    var text = value as string ?? (field.Nullable.Contains(version) ? null : string.Empty);
                    if (flexible) writer.WriteCompactString(text); else writer.WriteString(text);
                    break;
                default: // bytes and records
                    var length = field.Nullable.Contains(version) ? -1 : 0;
                    if (flexible) writer.WriteVarInt(length + 1); else writer.WriteInt32(length);
                    break;
            }
        }

        private static long Number(object? value) => value switch
        {
            long number => number,
            string text when text.StartsWith("0x", StringComparison.Ordinal) => long.Parse(text.AsSpan(2), NumberStyles.HexNumber, CultureInfo.InvariantCulture),
            string text => long.Parse(text, CultureInfo.InvariantCulture),
            _ => 0,
        };
    }
}
