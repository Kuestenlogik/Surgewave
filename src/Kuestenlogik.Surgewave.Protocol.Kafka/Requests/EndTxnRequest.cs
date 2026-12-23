namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// EndTxn request - Commits or aborts an ongoing transaction
/// </summary>
public sealed class EndTxnRequest : KafkaRequest
{
    /// <summary>The ID of the transaction to end.</summary>
    public required string TransactionalId { get; init; }

    /// <summary>The producer ID.</summary>
    public required long ProducerId { get; init; }

    /// <summary>The current epoch associated with the producer.</summary>
    public required short ProducerEpoch { get; init; }

    /// <summary><c>true</c> if the transaction was committed, false if it was aborted.</summary>
    public required bool Committed { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        WriteHeader(writer);

        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.EndTxn, ApiVersion);

        if (isFlexible)
        {
            writer.WriteCompactString(TransactionalId);
        }
        else
        {
            writer.WriteString(TransactionalId);
        }

        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
        writer.WriteBoolean(Committed);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // Tagged fields
        }
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static EndTxnRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = ProtocolVersions.IsFlexible(ApiKey.EndTxn, apiVersion);
        string transactionalId;
        long producerId;
        short producerEpoch;
        bool committed;

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            transactionalId = protocolReader.ReadCompactString() ?? string.Empty;
            producerId = protocolReader.ReadInt64();
            producerEpoch = protocolReader.ReadInt16();
            committed = protocolReader.ReadBoolean();

            // Skip tagged fields
            var tagCount = protocolReader.ReadVarInt();
            for (int t = 0; t < tagCount; t++)
            {
                protocolReader.ReadVarInt();
                var size = protocolReader.ReadVarInt();
                protocolReader.Skip(size);
            }
        }
        else
        {
            var length = BinaryHelpers.ReadInt16BigEndian(reader);
            transactionalId = length < 0 ? string.Empty : System.Text.Encoding.UTF8.GetString(reader.ReadBytes(length));
            producerId = BinaryHelpers.ReadInt64BigEndian(reader);
            producerEpoch = BinaryHelpers.ReadInt16BigEndian(reader);
            committed = reader.ReadByte() != 0;
        }

        return new EndTxnRequest
        {
            ApiKey = ApiKey.EndTxn,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            TransactionalId = transactionalId,
            ProducerId = producerId,
            ProducerEpoch = producerEpoch,
            Committed = committed
        };
    }
}

/// <summary>
/// EndTxn response
/// </summary>
public sealed class EndTxnResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The error code, or 0 if there was no error.</summary>
    public required ErrorCode ErrorCode { get; init; }

    /// <summary>v5+: the producer id the client continues with (transactions V2), -1 on an error.</summary>
    public long ProducerId { get; init; } = -1;

    /// <summary>v5+: the producer epoch the client continues with, bumped on every EndTxn under transactions V2.</summary>
    public short ProducerEpoch { get; init; } = -1;

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 3;

        writer.WriteInt32(CorrelationId);

        if (isFlexible)
        {
            writer.WriteVarInt(0); // Response header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);
        writer.WriteInt16((short)ErrorCode);

        if (ApiVersion >= 5)
        {
            writer.WriteInt64(ProducerId);
            writer.WriteInt16(ProducerEpoch);
        }

        if (isFlexible)
        {
            writer.WriteVarInt(0); // Tagged fields
        }
    }
}
