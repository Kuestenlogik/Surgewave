using System.Buffers.Binary;
using System.Text;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// A record's headers as names and values, to and from the block <see cref="Models.Message.Headers"/> holds:
/// <c>[count:int32]([nameLength:int32][name][valueLength:int32][value])*</c>, big-endian. No headers is no block.
/// </summary>
public static class RecordHeaders
{
    /// <summary>The block of <paramref name="headers"/>, in their order; a name may be there more than once.</summary>
    public static ReadOnlyMemory<byte> Encode(IReadOnlyCollection<KeyValuePair<string, ReadOnlyMemory<byte>>> headers)
    {
        ArgumentNullException.ThrowIfNull(headers);
        if (headers.Count == 0)
            return ReadOnlyMemory<byte>.Empty;

        var size = sizeof(int);
        foreach (var (name, value) in headers)
            size += (2 * sizeof(int)) + Encoding.UTF8.GetByteCount(name) + value.Length;

        var block = new byte[size];
        BinaryPrimitives.WriteInt32BigEndian(block, headers.Count);
        var at = sizeof(int);
        foreach (var (name, value) in headers)
        {
            var nameLength = Encoding.UTF8.GetBytes(name, block.AsSpan(at + sizeof(int)));
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(at), nameLength);
            at += sizeof(int) + nameLength;
            BinaryPrimitives.WriteInt32BigEndian(block.AsSpan(at), value.Length);
            at += sizeof(int);
            value.Span.CopyTo(block.AsSpan(at));
            at += value.Length;
        }

        return block;
    }

    /// <summary>The block of headers whose values are text.</summary>
    public static ReadOnlyMemory<byte> EncodeText(IEnumerable<KeyValuePair<string, string>>? headers) =>
        headers is null
            ? ReadOnlyMemory<byte>.Empty
            : Encode([.. headers.Select(h => KeyValuePair.Create<string, ReadOnlyMemory<byte>>(h.Key, Encoding.UTF8.GetBytes(h.Value ?? "")))]);

    /// <summary>The headers of <paramref name="block"/>, in their order. A null value reads as one of no bytes.</summary>
    /// <exception cref="InvalidDataException">The block does not hold what its lengths say.</exception>
    public static IReadOnlyList<KeyValuePair<string, ReadOnlyMemory<byte>>> Decode(ReadOnlyMemory<byte> block)
    {
        if (block.Length < sizeof(int))
            return [];

        var at = 0;
        var headers = new List<KeyValuePair<string, ReadOnlyMemory<byte>>>();
        for (var left = ReadInt32(); left > 0; left--)
        {
            var name = Encoding.UTF8.GetString(Take(ReadInt32()).Span);
            headers.Add(new(name, Take(Math.Max(0, ReadInt32()))));
        }

        return headers;

        int ReadInt32() => BinaryPrimitives.ReadInt32BigEndian(Take(sizeof(int)).Span);

        ReadOnlyMemory<byte> Take(int length)
        {
            if (length < 0 || length > block.Length - at)
                throw new InvalidDataException($"A record's header block ends before its {length} bytes at {at}");
            at += length;
            return block.Slice(at - length, length);
        }
    }
}
