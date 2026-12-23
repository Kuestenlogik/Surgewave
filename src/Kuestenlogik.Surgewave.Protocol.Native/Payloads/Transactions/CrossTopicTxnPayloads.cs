namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Transactions;

/// <summary>
/// Wire format for CrossTopicTxnBegin request.
/// </summary>
public readonly record struct CrossTopicTxnBeginRequestPayload
{
    /// <summary>Name of the producer; null for none.</summary>
    public string? ProducerId { get; init; }

    /// <summary>Seconds after which the transaction is aborted.</summary>
    public int TimeoutSeconds { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnBeginRequestPayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            ProducerId = reader.ReadString(),
            TimeoutSeconds = reader.ReadInt32()
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(ProducerId);
        writer.WriteInt32(TimeoutSeconds);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(ProducerId);
        writer.WriteInt32(TimeoutSeconds);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + (ProducerId != null ? System.Text.Encoding.UTF8.GetByteCount(ProducerId) : 0) +
        4;
}

/// <summary>
/// Wire format for CrossTopicTxnBegin response.
/// </summary>
public readonly record struct CrossTopicTxnBeginResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Id of the transaction.</summary>
    public string TransactionId { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnBeginResponsePayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            ErrorCode = reader.ReadUInt16(),
            TransactionId = reader.ReadString() ?? string.Empty
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteString(TransactionId);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteString(TransactionId);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + 2 + System.Text.Encoding.UTF8.GetByteCount(TransactionId ?? "");
}

/// <summary>
/// Wire format for CrossTopicTxnAddWrite request.
/// </summary>
public readonly record struct CrossTopicTxnAddWriteRequestPayload
{
    /// <summary>Id of the transaction.</summary>
    public string TransactionId { get; init; }

    /// <summary>Name of the topic.</summary>
    public string Topic { get; init; }

    /// <summary>Partition of the topic.</summary>
    public int Partition { get; init; }

    /// <summary>Key of the record; null for none.</summary>
    public byte[]? Key { get; init; }

    /// <summary>Value of the record.</summary>
    public byte[] Value { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnAddWriteRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        var transactionId = reader.ReadString() ?? string.Empty;
        var topic = reader.ReadString() ?? string.Empty;
        var partition = reader.ReadInt32();

        var hasKey = reader.ReadUInt8() != 0;
        byte[]? key = null;
        if (hasKey)
        {
            var keyLen = reader.ReadInt32();
            key = reader.ReadRaw(keyLen).ToArray();
        }

        var valueLen = reader.ReadInt32();
        var value = reader.ReadRaw(valueLen).ToArray();

        return new CrossTopicTxnAddWriteRequestPayload
        {
            TransactionId = transactionId,
            Topic = topic,
            Partition = partition,
            Key = key,
            Value = value
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TransactionId);
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);

        if (Key != null)
        {
            writer.WriteUInt8(1);
            writer.WriteInt32(Key.Length);
            // WriteRaw, not WriteBytes — SurgewavePayloadWriter.WriteBytes
            // emits an int32 length prefix of its own, which would double
            // up with the explicit one above and break the Read side
            // (Read expects [len][raw]). The WriteTo(IPayloadWriter) path
            // below uses WriteBytes against BigEndianWriter, whose
            // WriteBytes contract is "raw bytes, no prefix" — so the two
            // produce the same wire bytes by design.
            writer.WriteRaw(Key);
        }
        else
        {
            writer.WriteUInt8(0);
        }

        writer.WriteInt32(Value.Length);
        writer.WriteRaw(Value);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TransactionId);
        writer.WriteString(Topic);
        writer.WriteInt32(Partition);

        if (Key != null)
        {
            writer.WriteUInt8(1);
            writer.WriteInt32(Key.Length);
            writer.WriteBytes(Key);
        }
        else
        {
            writer.WriteUInt8(0);
        }

        writer.WriteInt32(Value.Length);
        writer.WriteBytes(Value);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(TransactionId ?? "") +
        2 + System.Text.Encoding.UTF8.GetByteCount(Topic ?? "") +
        4 + 1 + (Key != null ? 4 + Key.Length : 0) + 4 + (Value?.Length ?? 0);
}

/// <summary>
/// Wire format for CrossTopicTxnAddWrite response.
/// </summary>
public readonly record struct CrossTopicTxnAddWriteResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>How many records wait for the commit.</summary>
    public int PendingWriteCount { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnAddWriteResponsePayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            ErrorCode = reader.ReadUInt16(),
            PendingWriteCount = reader.ReadInt32()
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(PendingWriteCount);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(PendingWriteCount);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() => 2 + 4;
}

/// <summary>
/// Wire format for CrossTopicTxnCommit request.
/// </summary>
public readonly record struct CrossTopicTxnCommitRequestPayload
{
    /// <summary>Id of the transaction.</summary>
    public string TransactionId { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnCommitRequestPayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            TransactionId = reader.ReadString() ?? string.Empty
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TransactionId);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TransactionId);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(TransactionId ?? "");
}

/// <summary>
/// Wire format for CrossTopicTxnCommit response.
/// </summary>
public readonly record struct CrossTopicTxnCommitResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>How many topics were written to.</summary>
    public int TopicsWritten { get; init; }

    /// <summary>How many records were written.</summary>
    public int MessagesWritten { get; init; }

    /// <summary>How long it took, in milliseconds.</summary>
    public long DurationMs { get; init; }

    /// <summary>Why it failed; null when it did not.</summary>
    public string? Error { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnCommitResponsePayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            ErrorCode = reader.ReadUInt16(),
            TopicsWritten = reader.ReadInt32(),
            MessagesWritten = reader.ReadInt32(),
            DurationMs = reader.ReadInt64(),
            Error = reader.ReadString()
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(TopicsWritten);
        writer.WriteInt32(MessagesWritten);
        writer.WriteInt64(DurationMs);
        writer.WriteString(Error);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
        writer.WriteInt32(TopicsWritten);
        writer.WriteInt32(MessagesWritten);
        writer.WriteInt64(DurationMs);
        writer.WriteString(Error);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + 4 + 4 + 8 + 2 + (Error != null ? System.Text.Encoding.UTF8.GetByteCount(Error) : 0);
}

/// <summary>
/// Wire format for CrossTopicTxnAbort request.
/// </summary>
public readonly record struct CrossTopicTxnAbortRequestPayload
{
    /// <summary>Id of the transaction.</summary>
    public string TransactionId { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnAbortRequestPayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            TransactionId = reader.ReadString() ?? string.Empty
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(TransactionId);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(TransactionId);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() =>
        2 + System.Text.Encoding.UTF8.GetByteCount(TransactionId ?? "");
}

/// <summary>
/// Wire format for CrossTopicTxnAbort response.
/// </summary>
public readonly record struct CrossTopicTxnAbortResponsePayload
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static CrossTopicTxnAbortResponsePayload Read(ref SurgewavePayloadReader reader)
        => new()
        {
            ErrorCode = reader.ReadUInt16()
        };

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteUInt16(ErrorCode);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() => 2;
}
