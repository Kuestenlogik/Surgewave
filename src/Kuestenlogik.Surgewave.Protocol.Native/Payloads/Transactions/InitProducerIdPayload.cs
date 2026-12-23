using Kuestenlogik.Surgewave.Protocol.Native.Payloads;

namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Transactions;

/// <summary>
/// Wire format for InitProducerId request.
/// Shared between broker (read) and client (write) to ensure consistency.
/// </summary>
public readonly record struct InitProducerIdRequestPayload
{
    /// <summary>Id of the transactional producer; null for one that is only idempotent.</summary>
    public string? TransactionalId { get; init; }

    /// <summary>How long a transaction may take before it is aborted, in milliseconds.</summary>
    public int TransactionTimeoutMs { get; init; }

    /// <summary>Id the producer has; -1 for none yet.</summary>
    public long ProducerId { get; init; }

    /// <summary>Epoch the producer has; -1 for none yet.</summary>
    public short ProducerEpoch { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static InitProducerIdRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new InitProducerIdRequestPayload
        {
            TransactionalId = reader.ReadString(),
            TransactionTimeoutMs = reader.ReadInt32(),
            ProducerId = reader.ReadInt64(),
            ProducerEpoch = reader.ReadInt16()
        };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TransactionalId);
        writer.WriteInt32(TransactionTimeoutMs);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TransactionalId);
        writer.WriteInt32(TransactionTimeoutMs);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize() =>
        2 + (TransactionalId != null ? System.Text.Encoding.UTF8.GetByteCount(TransactionalId) : 0) + // TransactionalId (length prefix + bytes)
        4 +                                           // TransactionTimeoutMs
        8 +                                           // ProducerId
        2;                                            // ProducerEpoch
}

/// <summary>
/// Wire format for InitProducerId response.
/// Shared between broker (write) and client (read) to ensure consistency.
/// </summary>
public readonly record struct InitProducerIdResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Id of the producer.</summary>
    public long ProducerId { get; init; }

    /// <summary>Epoch of the producer, which shuts out older instances of it.</summary>
    public short ProducerEpoch { get; init; }

    /// <summary>
    /// Read payload from binary data. Zero-copy for the span.
    /// </summary>
    public static InitProducerIdResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        return new InitProducerIdResponsePayload
        {
            ErrorCode = reader.ReadUInt16(),
            ProducerId = reader.ReadInt64(),
            ProducerEpoch = reader.ReadInt16()
        };
    }

    /// <summary>
    /// Write payload to binary buffer. Use with pre-sized or pooled buffers.
    /// </summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
    }

    /// <summary>
    /// Write payload using IPayloadWriter interface (for BigEndianWriter and other implementations).
    /// </summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt64(ProducerId);
        writer.WriteInt16(ProducerEpoch);
    }

    /// <summary>
    /// Estimate buffer size needed for this payload.
    /// </summary>
    public int EstimateSize() =>
        2 +  // ErrorCode
        8 +  // ProducerId
        2;   // ProducerEpoch
}
