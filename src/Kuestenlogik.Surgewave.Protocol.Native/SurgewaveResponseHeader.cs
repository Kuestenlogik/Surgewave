using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Response header for Surgewave native protocol
/// </summary>
public readonly struct SurgewaveResponseHeader
{
    /// <summary>What is special about the answer.</summary>
    public SurgewaveProtocolFlags Flags { get; init; }

    /// <summary>Number of the request it answers.</summary>
    public uint RequestId { get; init; }

    /// <summary>What was asked for.</summary>
    public SurgewaveOpCode OpCode { get; init; }

    /// <summary>Why it failed; <see cref="SurgewaveErrorCode.None"/> when it did not.</summary>
    public SurgewaveErrorCode ErrorCode { get; init; }

    /// <summary>Length of the payload in bytes.</summary>
    public int PayloadLength { get; init; }

    /// <summary>Length of the header in bytes.</summary>
    public const int Size = 14; // flags(1) + reserved(1) + requestId(4) + opCode(2) + errorCode(2) + payloadLength(4)

    /// <summary>Writes the header to a buffer.</summary>
    public void WriteTo(Span<byte> buffer)
    {
        buffer[0] = (byte)Flags;
        buffer[1] = 0; // Reserved
        BinaryPrimitives.WriteUInt32BigEndian(buffer[2..], RequestId);
        BinaryPrimitives.WriteUInt16BigEndian(buffer[6..], (ushort)OpCode);
        BinaryPrimitives.WriteUInt16BigEndian(buffer[8..], (ushort)ErrorCode);
        BinaryPrimitives.WriteInt32BigEndian(buffer[10..], PayloadLength);
    }

    /// <summary>Reads a header from a buffer.</summary>
    public static SurgewaveResponseHeader ReadFrom(ReadOnlySpan<byte> buffer)
    {
        return new SurgewaveResponseHeader
        {
            Flags = (SurgewaveProtocolFlags)buffer[0],
            RequestId = BinaryPrimitives.ReadUInt32BigEndian(buffer[2..]),
            OpCode = (SurgewaveOpCode)BinaryPrimitives.ReadUInt16BigEndian(buffer[6..]),
            ErrorCode = (SurgewaveErrorCode)BinaryPrimitives.ReadUInt16BigEndian(buffer[8..]),
            PayloadLength = BinaryPrimitives.ReadInt32BigEndian(buffer[10..])
        };
    }
}
