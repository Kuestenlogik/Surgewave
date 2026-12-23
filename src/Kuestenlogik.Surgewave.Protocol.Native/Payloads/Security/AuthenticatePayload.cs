namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Security;

/// <summary>
/// A message of a client that signs in, and the broker's answer to it, which has the same form as far as it goes:
/// whether the sign-in is over, and what the mechanism has to say.
/// </summary>
/// <param name="Mechanism">The SASL mechanism.</param>
/// <param name="Message">What the mechanism says.</param>
public readonly record struct AuthenticatePayload(string Mechanism, ReadOnlyMemory<byte> Message)
{
    /// <summary>The request as it is sent.</summary>
    public byte[] ToArray()
    {
        var buffer = new byte[sizeof(short) + System.Text.Encoding.UTF8.GetByteCount(Mechanism) + sizeof(int) + Message.Length];
        var writer = new SurgewavePayloadWriter(buffer);
        writer.WriteString(Mechanism);
        writer.WriteBytes(Message.Span);
        return buffer;
    }

    /// <summary>Reads the request.</summary>
    public static AuthenticatePayload Read(ReadOnlyMemory<byte> payload)
    {
        var reader = new SurgewavePayloadReader(payload.Span);
        return new AuthenticatePayload(reader.ReadString() ?? "", reader.ReadBytes().ToArray());
    }

    /// <summary>The answer as it is sent.</summary>
    public static byte[] Answer(bool complete, ReadOnlySpan<byte> message)
    {
        var buffer = new byte[sizeof(byte) + sizeof(int) + message.Length];
        var writer = new SurgewavePayloadWriter(buffer);
        writer.WriteBoolean(complete);
        writer.WriteBytes(message);
        return buffer;
    }

    /// <summary>Reads the answer.</summary>
    public static (bool Complete, byte[] Message) ReadAnswer(ReadOnlySpan<byte> payload)
    {
        var reader = new SurgewavePayloadReader(payload);
        return (reader.ReadBoolean(), reader.ReadBytes().ToArray());
    }
}
