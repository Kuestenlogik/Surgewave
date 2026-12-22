using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Protocol.Amqp;

/// <summary>
/// The properties of a message's content header, to and from the headers of a record (#335).
/// </summary>
/// <remarks>
/// An entry of the message's <c>headers</c> table is a record header of its name, its value as text or as the bytes
/// it has; the other properties are record headers named <c>amqp.</c> and the property, such as
/// <c>amqp.content-type</c>. Back the same way, a record header a producer of any protocol wrote is an entry of the
/// table, as a long string. An entry that holds a table or an array is not carried: a record header has no such
/// value.
/// </remarks>
internal static class AmqpBasicProperties
{
    private const string Prefix = "amqp.";
    private const string Timestamp = "timestamp";
    private const string HeadersTable = "headers";

    private enum Kind
    {
        ShortString,
        Octet,
        Seconds,
        Table,
    }

    // In the order of their flags, the first at bit 15.
    private static readonly (string Name, Kind Kind)[] Properties =
    [
        ("content-type", Kind.ShortString),
        ("content-encoding", Kind.ShortString),
        (HeadersTable, Kind.Table),
        ("delivery-mode", Kind.Octet),
        ("priority", Kind.Octet),
        ("correlation-id", Kind.ShortString),
        ("reply-to", Kind.ShortString),
        ("expiration", Kind.ShortString),
        ("message-id", Kind.ShortString),
        (Timestamp, Kind.Seconds),
        ("type", Kind.ShortString),
        ("user-id", Kind.ShortString),
        ("app-id", Kind.ShortString),
        ("cluster-id", Kind.ShortString),
    ];

    /// <summary>The record headers of the property flags and list of a content header frame.</summary>
    /// <exception cref="InvalidDataException">The list ends before what its flags and lengths say.</exception>
    public static ReadOnlyMemory<byte> ToRecordHeaders(ReadOnlyMemory<byte> flagsAndProperties)
    {
        var from = new Reader(flagsAndProperties);
        var flags = from.UInt16();
        var headers = new List<KeyValuePair<string, ReadOnlyMemory<byte>>>();
        for (var i = 0; i < Properties.Length; i++)
        {
            if ((flags & (0x8000 >> i)) == 0)
                continue;
            var (name, kind) = Properties[i];
            switch (kind)
            {
                case Kind.ShortString:
                    headers.Add(new(Prefix + name, from.Take(from.Byte())));
                    break;
                case Kind.Octet:
                    headers.Add(new(Prefix + name, Text(from.Byte())));
                    break;
                case Kind.Seconds:
                    headers.Add(new(Prefix + name, Text(from.UInt64())));
                    break;
                default:
                    ReadTable(from.Take(checked((int)from.UInt32())), headers);
                    break;
            }
        }

        return RecordHeaders.Encode(headers);
    }

    /// <summary>The property flags and list of a delivery of the record.</summary>
    /// <param name="recordHeaders">The record's headers.</param>
    /// <param name="recordTimestamp">
    /// The record's timestamp in milliseconds, told where the publisher gave no timestamp of its own.
    /// </param>
    public static byte[] FromRecordHeaders(ReadOnlyMemory<byte> recordHeaders, long recordTimestamp)
    {
        var given = new Dictionary<string, ReadOnlyMemory<byte>>(StringComparer.Ordinal);
        using var table = new MemoryStream();
        foreach (var (name, value) in RecordHeaders.Decode(recordHeaders))
        {
            if (name.StartsWith(Prefix, StringComparison.Ordinal) && IsProperty(name[Prefix.Length..], value))
            {
                given[name[Prefix.Length..]] = value;
                continue;
            }

            // The name of an entry is a short string.
            var nameBytes = Encoding.UTF8.GetBytes(name);
            if (nameBytes.Length > byte.MaxValue)
                continue;
            table.WriteByte((byte)nameBytes.Length);
            table.Write(nameBytes);
            table.WriteByte((byte)'S');
            WriteUInt32(table, (uint)value.Length);
            table.Write(value.Span);
        }

        if (!given.ContainsKey(Timestamp) && recordTimestamp >= 0)
            given[Timestamp] = Text(recordTimestamp / 1000);

        ushort flags = 0;
        using var list = new MemoryStream();
        for (var i = 0; i < Properties.Length; i++)
        {
            var (name, kind) = Properties[i];
            if (kind == Kind.Table)
            {
                if (table.Length == 0)
                    continue;
                WriteUInt32(list, (uint)table.Length);
                table.WriteTo(list);
            }
            else if (!given.TryGetValue(name, out var value))
            {
                continue;
            }
            else if (kind == Kind.ShortString)
            {
                list.WriteByte((byte)value.Length);
                list.Write(value.Span);
            }
            else if (kind == Kind.Octet)
            {
                list.WriteByte(byte.Parse(value.Span, CultureInfo.InvariantCulture));
            }
            else
            {
                var seconds = new byte[8];
                BinaryPrimitives.WriteUInt64BigEndian(seconds, ulong.Parse(value.Span, CultureInfo.InvariantCulture));
                list.Write(seconds);
            }

            flags |= (ushort)(0x8000 >> i);
        }

        var result = new byte[2 + list.Length];
        BinaryPrimitives.WriteUInt16BigEndian(result, flags);
        list.ToArray().CopyTo(result, 2);
        return result;
    }

    // A record header another client named so may hold what the property cannot: it is an entry of the table then.
    private static bool IsProperty(string name, ReadOnlyMemory<byte> value) =>
        Array.Find(Properties, p => p.Name == name) is { Name: not null } property
        && property.Kind switch
        {
            Kind.ShortString => value.Length <= byte.MaxValue,
            Kind.Octet => byte.TryParse(value.Span, CultureInfo.InvariantCulture, out _),
            Kind.Seconds => ulong.TryParse(value.Span, CultureInfo.InvariantCulture, out _),
            _ => false,
        };

    private static void ReadTable(ReadOnlyMemory<byte> table, List<KeyValuePair<string, ReadOnlyMemory<byte>>> headers)
    {
        var from = new Reader(table);
        while (!from.AtEnd)
        {
            var name = Encoding.UTF8.GetString(from.Take(from.Byte()).Span);
            var type = (char)from.Byte();
            ReadOnlyMemory<byte>? value = type switch
            {
                't' => Text(from.Byte() != 0 ? "true" : "false"),
                'b' => Text((sbyte)from.Byte()),
                'B' => Text(from.Byte()),
                's' => Text((short)from.UInt16()),
                'u' => Text(from.UInt16()),
                'I' => Text((int)from.UInt32()),
                'i' => Text(from.UInt32()),
                'l' => Text((long)from.UInt64()),
                'f' => Text(BinaryPrimitives.ReadSingleBigEndian(from.Take(4).Span)),
                'd' => Text(BinaryPrimitives.ReadDoubleBigEndian(from.Take(8).Span)),
                'D' => Text(DecimalOf(from.Byte(), from.UInt32())),
                'T' => Text(from.UInt64()),
                'S' or 'x' => from.Take(checked((int)from.UInt32())),
                'V' => ReadOnlyMemory<byte>.Empty,
                'A' or 'F' => Skip(from),
                _ => throw new InvalidDataException($"An AMQP header has the unknown type '{type}'"),
            };
            if (value is { } known)
                headers.Add(new(name, known));
        }

        static ReadOnlyMemory<byte>? Skip(Reader from)
        {
            from.Take(checked((int)from.UInt32()));
            return null;
        }

        // Clients write a negative number in two ways: Java and Python in two's complement, .NET with a sign bit before
        // its amount. Up to 2^30 the second-highest bit tells which.
        static decimal DecimalOf(byte scale, uint unscaled)
        {
            if (scale > 28)
                throw new InvalidDataException($"An AMQP decimal has the scale {scale}");
            var negative = (unscaled & 0x80000000) != 0;
            var amount = !negative ? unscaled : (unscaled & 0x40000000) != 0 ? 0u - unscaled : unscaled & 0x7fffffff;
            return new decimal(unchecked((int)amount), 0, 0, negative, scale);
        }
    }

    private static ReadOnlyMemory<byte> Text(IFormattable value) => Text(value.ToString(null, CultureInfo.InvariantCulture));

    private static ReadOnlyMemory<byte> Text(string value) => Encoding.UTF8.GetBytes(value);

    private static void WriteUInt32(MemoryStream stream, uint value)
    {
        Span<byte> bytes = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(bytes, value);
        stream.Write(bytes);
    }

    private sealed class Reader(ReadOnlyMemory<byte> data)
    {
        private int _at;

        public bool AtEnd => _at == data.Length;

        public byte Byte() => Take(1).Span[0];

        public ushort UInt16() => BinaryPrimitives.ReadUInt16BigEndian(Take(2).Span);

        public uint UInt32() => BinaryPrimitives.ReadUInt32BigEndian(Take(4).Span);

        public ulong UInt64() => BinaryPrimitives.ReadUInt64BigEndian(Take(8).Span);

        public ReadOnlyMemory<byte> Take(int length)
        {
            if (length > data.Length - _at)
                throw new InvalidDataException($"The properties of an AMQP message end before their {length} bytes at {_at}");
            _at += length;
            return data.Slice(_at - length, length);
        }
    }
}
