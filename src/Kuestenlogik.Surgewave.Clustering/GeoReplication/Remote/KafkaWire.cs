using System.Buffers;
using System.Buffers.Binary;
using System.Text;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;

/// <summary>Writes the fields of a Kafka request of a version before the flexible ones: big-endian, no tagged fields.</summary>
internal sealed class KafkaRequestWriter
{
    private readonly ArrayBufferWriter<byte> _buffer = new(256);

    public ReadOnlyMemory<byte> Written => _buffer.WrittenMemory;

    public void Int8(sbyte value)
    {
        _buffer.GetSpan(1)[0] = unchecked((byte)value);
        _buffer.Advance(1);
    }

    public void Bool(bool value) => Int8(value ? (sbyte)1 : (sbyte)0);

    public void Int16(short value)
    {
        BinaryPrimitives.WriteInt16BigEndian(_buffer.GetSpan(2), value);
        _buffer.Advance(2);
    }

    public void Int32(int value)
    {
        BinaryPrimitives.WriteInt32BigEndian(_buffer.GetSpan(4), value);
        _buffer.Advance(4);
    }

    public void Int64(long value)
    {
        BinaryPrimitives.WriteInt64BigEndian(_buffer.GetSpan(8), value);
        _buffer.Advance(8);
    }

    public void String(string? value)
    {
        if (value is null)
        {
            Int16(-1);
            return;
        }

        Int16(checked((short)Encoding.UTF8.GetByteCount(value)));
        _buffer.Advance(Encoding.UTF8.GetBytes(value, _buffer.GetSpan(Encoding.UTF8.GetMaxByteCount(value.Length))));
    }

    public void Bytes(ReadOnlySpan<byte> value)
    {
        Int32(value.Length);
        _buffer.Write(value);
    }

    public void Raw(ReadOnlySpan<byte> value) => _buffer.Write(value);
}

/// <summary>Reads the fields of a Kafka response of a version before the flexible ones.</summary>
internal ref struct KafkaResponseReader(ReadOnlyMemory<byte> body)
{
    private readonly ReadOnlyMemory<byte> _body = body;
    private int _position;

    private ReadOnlySpan<byte> Take(int count)
    {
        if ((uint)count > (uint)(_body.Length - _position))
            throw new InvalidDataException("The remote cluster's answer ends before its fields do");
        var taken = _body.Span.Slice(_position, count);
        _position += count;
        return taken;
    }

    public sbyte Int8() => unchecked((sbyte)Take(1)[0]);

    public bool Bool() => Take(1)[0] != 0;

    public short Int16() => BinaryPrimitives.ReadInt16BigEndian(Take(2));

    public int Int32() => BinaryPrimitives.ReadInt32BigEndian(Take(4));

    public long Int64() => BinaryPrimitives.ReadInt64BigEndian(Take(8));

    public string? String()
    {
        var length = Int16();
        return length < 0 ? null : Encoding.UTF8.GetString(Take(length));
    }

    public ReadOnlyMemory<byte> Bytes()
    {
        var length = Int32();
        if (length <= 0)
            return ReadOnlyMemory<byte>.Empty;
        Take(length);
        return _body.Slice(_position - length, length);
    }

    /// <summary>The number of elements that follow, 0 for an array that is null.</summary>
    public int Count()
    {
        // No element is shorter than a byte, so a count above what is left is not one.
        var count = Int32();
        return count <= _body.Length - _position ? Math.Max(0, count) : throw new InvalidDataException("The remote cluster's answer names more elements than it has");
    }

    public void SkipInt32s()
    {
        for (var i = Count(); i > 0; i--)
            Int32();
    }
}
