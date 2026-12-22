namespace Kuestenlogik.Surgewave.Protocol.Amqp;

/// <summary>
/// Holds state for an in-progress AMQP Basic.Publish sequence.
/// A publish spans three kinds of frames: Method (Basic.Publish) → Header → Body.
/// Each channel has one of its own: the frames of two channels may come in turns.
/// </summary>
internal sealed class AmqpPendingPublish
{
    private readonly MemoryStream _body = new();

    /// <summary>Exchange name from the Basic.Publish method frame (may be empty for default exchange).</summary>
    public string Exchange { get; private set; } = "";

    /// <summary>Routing key from the Basic.Publish method frame.</summary>
    public string RoutingKey { get; private set; } = "";

    /// <summary>The message's properties as record headers.</summary>
    public ReadOnlyMemory<byte> Headers { get; private set; }

    /// <summary>Whether a Basic.Publish method frame has been received and its content header is awaited.</summary>
    public bool AwaitsHeader { get; private set; }

    /// <summary>Number of body bytes still to arrive.</summary>
    public long RemainingBytes { get; private set; }

    /// <summary>Begins a publish.</summary>
    public void Begin(string exchange, string routingKey)
    {
        (Exchange, RoutingKey, Headers, AwaitsHeader, RemainingBytes) = (exchange, routingKey, default, true, 0);
        _body.SetLength(0);
    }

    /// <summary>Takes the content header; the message is complete when it has no body.</summary>
    public bool TakeHeader(ulong bodySize, ReadOnlyMemory<byte> headers)
    {
        if (bodySize > (ulong)Array.MaxLength)
            throw new InvalidDataException($"An AMQP message of {bodySize} bytes is larger than any this broker can hold");
        (AwaitsHeader, Headers, RemainingBytes) = (false, headers, (long)bodySize);
        return bodySize == 0;
    }

    /// <summary>Takes a body frame; whether the message is complete with it.</summary>
    public bool TakeBody(ReadOnlySpan<byte> part)
    {
        if (part.Length > RemainingBytes)
            throw new InvalidDataException("An AMQP message has more bytes than its header says");
        // Written as it comes, not reserved by what the header claims.
        _body.Write(part);
        RemainingBytes -= part.Length;
        return RemainingBytes == 0;
    }

    /// <summary>The body of a complete message.</summary>
    public byte[] Body => _body.ToArray();
}
