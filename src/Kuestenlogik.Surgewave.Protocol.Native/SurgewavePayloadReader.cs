using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;

namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Efficient binary reader for Surgewave protocol payloads
/// </summary>
/// <remarks>
/// A read past the end of the payload, or of a length the payload does not have, is a
/// <see cref="SurgewavePayloadException"/>: the payload is not what the reader was told it is.
/// </remarks>
public ref struct SurgewavePayloadReader
{
    private readonly ReadOnlySpan<byte> _buffer;
    private int _position;

    /// <summary>Creates a reader at the start of a buffer.</summary>
    public SurgewavePayloadReader(ReadOnlySpan<byte> buffer)
    {
        _buffer = buffer;
        _position = 0;
    }

    /// <summary>How many bytes have been read.</summary>
    public int Position => _position;

    /// <summary>How many bytes are left.</summary>
    public int Remaining => _buffer.Length - _position;

    /// <summary>Reads a signed byte.</summary>
    public sbyte ReadInt8() => (sbyte)Take(1)[0];

    /// <summary>Reads a byte.</summary>
    public byte ReadUInt8() => Take(1)[0];

    /// <summary>Reads a signed number of 2 bytes.</summary>
    public short ReadInt16() => BinaryPrimitives.ReadInt16BigEndian(Take(2));

    /// <summary>Reads a number of 2 bytes.</summary>
    public ushort ReadUInt16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2));

    /// <summary>Reads a signed number of 4 bytes.</summary>
    public int ReadInt32() => BinaryPrimitives.ReadInt32BigEndian(Take(4));

    /// <summary>Reads a number of 4 bytes.</summary>
    public uint ReadUInt32() => BinaryPrimitives.ReadUInt32BigEndian(Take(4));

    /// <summary>Reads a signed number of 8 bytes.</summary>
    public long ReadInt64() => BinaryPrimitives.ReadInt64BigEndian(Take(8));

    /// <summary>Reads a number of 8 bytes.</summary>
    public ulong ReadUInt64() => BinaryPrimitives.ReadUInt64BigEndian(Take(8));

    /// <summary>Reads text, or null.</summary>
    public string? ReadString()
    {
        var length = ReadInt16();
        if (length < 0) return null;

        return Encoding.UTF8.GetString(Take(length));
    }

    /// <summary>Reads bytes with their length in front.</summary>
    public ReadOnlySpan<byte> ReadBytes() => Take(ReadInt32());

    /// <summary>
    /// Read raw bytes without a length prefix (length is provided externally)
    /// </summary>
    public ReadOnlySpan<byte> ReadRaw(int length) => Take(length);

    /// <summary>Passes over bytes.</summary>
    public void Skip(int bytes) => Take(bytes);

    /// <summary>
    /// Read a boolean value (1 byte: 0=false, non-zero=true)
    /// </summary>
    public bool ReadBoolean() => Take(1)[0] != 0;

    /// <summary>
    /// Read a nullable string with explicit null marker (1 byte prefix)
    /// </summary>
    public string? ReadNullableString()
    {
        var hasValue = ReadBoolean();
        return hasValue ? ReadString() : null;
    }

    /// <summary>
    /// Read a message's header block (<see cref="NativeMessageHeaderCodec"/>); null if it has no headers.
    /// </summary>
    public Dictionary<string, byte[]>? ReadHeaders()
    {
        var headers = NativeMessageHeaderCodec.Decode(_buffer[_position..], out var length);
        Skip(length);
        return headers;
    }

    // The next count bytes, and the position behind them. One comparison covers a negative count and one past the end.
    private ReadOnlySpan<byte> Take(int count)
    {
        if ((uint)count > (uint)(_buffer.Length - _position))
            throw SurgewavePayloadException.At(_position, count, _buffer.Length - _position);

        var taken = _buffer.Slice(_position, count);
        _position += count;
        return taken;
    }
}
