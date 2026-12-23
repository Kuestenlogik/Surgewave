using System.Buffers.Binary;

namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Request header for Surgewave native protocol
/// </summary>
public readonly struct SurgewaveRequestHeader
{
    /// <summary>What is special about the request.</summary>
    public SurgewaveProtocolFlags Flags { get; init; }

    /// <summary>Number the answer will carry.</summary>
    public uint RequestId { get; init; }

    /// <summary>What is asked for.</summary>
    public SurgewaveOpCode OpCode { get; init; }

    /// <summary>Length of the payload in bytes.</summary>
    public int PayloadLength { get; init; }

    /// <summary>Writes the header to a buffer.</summary>
    public void WriteTo(Span<byte> buffer)
    {
        buffer[0] = (byte)Flags;
        buffer[1] = 0; // Reserved
        BinaryPrimitives.WriteUInt32BigEndian(buffer[2..], RequestId);
        BinaryPrimitives.WriteUInt16BigEndian(buffer[6..], (ushort)OpCode);
        BinaryPrimitives.WriteInt32BigEndian(buffer[8..], PayloadLength);
    }

    /// <summary>Reads a header from a buffer.</summary>
    public static SurgewaveRequestHeader ReadFrom(ReadOnlySpan<byte> buffer)
    {
        return new SurgewaveRequestHeader
        {
            Flags = (SurgewaveProtocolFlags)buffer[0],
            RequestId = BinaryPrimitives.ReadUInt32BigEndian(buffer[2..]),
            OpCode = (SurgewaveOpCode)BinaryPrimitives.ReadUInt16BigEndian(buffer[6..]),
            PayloadLength = BinaryPrimitives.ReadInt32BigEndian(buffer[8..])
        };
    }
}
