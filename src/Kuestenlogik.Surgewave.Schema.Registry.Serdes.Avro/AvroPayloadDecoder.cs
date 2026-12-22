using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;
using Kuestenlogik.Surgewave.Schema.Registry.Client;

namespace Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro;

/// <summary>
/// Turns Avro payloads into JSON by their schema, without a type to read them into (#62).
/// </summary>
/// <remarks>
/// The JSON is for reading and not Avro's own JSON encoding: a union is the value it holds, bytes are base64, a decimal is
/// a number, and dates and times are written as ISO 8601. A payload that <see cref="SchemaRegistryAvroSerializer{T}"/>
/// wrote without a serializer of the caller's is JSON already, and is given back as it is.
/// </remarks>
public sealed class AvroPayloadDecoder : IPayloadDecoder
{
    private readonly ConcurrentDictionary<string, AvroType> _types = new(StringComparer.Ordinal);

    /// <inheritdoc/>
    public string SchemaType => "AVRO";

    /// <inheritdoc/>
    public string DecodeToJson(SchemaInfo schema, ReadOnlyMemory<byte> payload)
    {
        ArgumentNullException.ThrowIfNull(schema);

        var type = _types.GetOrAdd(schema.SchemaString, AvroType.Parse);
        var buffer = new ArrayBufferWriter<byte>();
        try
        {
            using (var json = new Utf8JsonWriter(buffer))
            {
                var reader = new AvroReader(payload.Span);
                reader.Write(type, json, depth: 0);
                if (!reader.AtEnd)
                    throw new InvalidDataException("The payload goes on behind the value its schema describes.");
            }

            return Encoding.UTF8.GetString(buffer.WrittenSpan);
        }
        catch (InvalidDataException)
        {
            // Never both: JSON begins with a character that is no beginning of a value whose length the rest fits.
            if (IsJsonObject(payload))
                return Encoding.UTF8.GetString(payload.Span);
            throw;
        }
    }

    private static bool IsJsonObject(ReadOnlyMemory<byte> payload)
    {
        try
        {
            using var document = JsonDocument.Parse(payload);
            return document.RootElement.ValueKind is JsonValueKind.Object or JsonValueKind.Array;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private enum Kind { Null, Boolean, Int, Long, Float, Double, Bytes, String, Record, Enum, Array, Map, Union, Fixed }

    private sealed class AvroType(Kind kind)
    {
        private static readonly Dictionary<string, Kind> Primitives = new(StringComparer.Ordinal)
        {
            ["null"] = Kind.Null, ["boolean"] = Kind.Boolean, ["int"] = Kind.Int, ["long"] = Kind.Long,
            ["float"] = Kind.Float, ["double"] = Kind.Double, ["bytes"] = Kind.Bytes, ["string"] = Kind.String,
        };

        public Kind Kind { get; } = kind;

        public string? Logical { get; private init; }

        public int Scale { get; private init; }

        // The length of a fixed.
        public int Size { get; private init; }

        public string[] Symbols { get; private init; } = [];

        // The element of an array, the value of a map, the branches of a union.
        public AvroType[] Items { get; private set; } = [];

        public (string Name, AvroType Type)[] Fields { get; private set; } = [];

        public static AvroType Parse(string schema)
        {
            try
            {
                using var document = JsonDocument.Parse(schema);
                return Parse(document.RootElement, null, new Dictionary<string, AvroType>(StringComparer.Ordinal));
            }
            catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
            {
                throw new InvalidDataException("The schema is not an Avro schema: " + ex.Message, ex);
            }
        }

        private static AvroType Parse(JsonElement schema, string? space, Dictionary<string, AvroType> named)
        {
            if (schema.ValueKind == JsonValueKind.Array)
                return new AvroType(Kind.Union) { Items = [.. schema.EnumerateArray().Select(branch => Parse(branch, space, named))] };

            if (schema.ValueKind == JsonValueKind.String)
            {
                var name = schema.GetString()!;
                if (Primitives.TryGetValue(name, out var primitive))
                    return new AvroType(primitive);
                return named.GetValueOrDefault(FullName(name, space)) ?? named.GetValueOrDefault(name)
                    ?? throw new InvalidDataException($"The schema names the type {name}, which it does not define.");
            }

            // {"type": {"type": ...}} is what it holds, and so is {"type": [...]}.
            var type = schema.GetProperty("type");
            if (type.ValueKind != JsonValueKind.String)
                return Parse(type, space, named);

            var logical = schema.TryGetProperty("logicalType", out var l) ? l.GetString() : null;
            var scale = schema.TryGetProperty("scale", out var s) ? s.GetInt32() : 0;
            switch (type.GetString())
            {
                case "array":
                    return new AvroType(Kind.Array) { Items = [Parse(schema.GetProperty("items"), space, named)] };
                case "map":
                    return new AvroType(Kind.Map) { Items = [Parse(schema.GetProperty("values"), space, named)] };
                case "enum":
                    return Named(new AvroType(Kind.Enum) { Symbols = [.. schema.GetProperty("symbols").EnumerateArray().Select(e => e.GetString()!)] });
                case "fixed":
                    return Named(new AvroType(Kind.Fixed) { Size = schema.GetProperty("size").GetInt32(), Logical = logical, Scale = scale });
                case "record" or "error":
                    // Named before its fields are read: one of them may be of the record's own type.
                    var record = Named(new AvroType(Kind.Record));
                    record.Fields = [.. schema.GetProperty("fields").EnumerateArray()
                        .Select(field => (field.GetProperty("name").GetString()!, Parse(field.GetProperty("type"), space, named)))];
                    return record;
                case { } name when Primitives.TryGetValue(name, out var primitive):
                    return new AvroType(primitive) { Logical = logical, Scale = scale };
                default:
                    return Parse(type, space, named);
            }

            AvroType Named(AvroType defined)
            {
                var name = schema.GetProperty("name").GetString()!;
                if (name.LastIndexOf('.') is >= 0 and var dot)
                    space = name[..dot];
                else if (schema.TryGetProperty("namespace", out var own))
                    space = own.GetString();
                named[FullName(name, space)] = defined;
                return defined;
            }
        }

        private static string FullName(string name, string? space) =>
            name.Contains('.', StringComparison.Ordinal) || string.IsNullOrEmpty(space) ? name : $"{space}.{name}";
    }

    private ref struct AvroReader(ReadOnlySpan<byte> data)
    {
        private const int MaxDepth = 64;

        private ReadOnlySpan<byte> _rest = data;

        // Elements that take no bytes, of which a few bytes could name billions.
        private int _empty;

        public readonly bool AtEnd => _rest.IsEmpty;

        public void Write(AvroType type, Utf8JsonWriter json, int depth)
        {
            if (depth > MaxDepth)
                throw new InvalidDataException($"The payload is nested more than {MaxDepth} deep.");

            switch (type.Kind)
            {
                case Kind.Null:
                    json.WriteNullValue();
                    break;
                case Kind.Boolean:
                    json.WriteBooleanValue(Take(1)[0] != 0);
                    break;
                case Kind.Int or Kind.Long:
                    WriteWhole(type, ReadLong(), json);
                    break;
                case Kind.Float:
                    WriteReal(BinaryPrimitives.ReadSingleLittleEndian(Take(4)), json);
                    break;
                case Kind.Double:
                    WriteReal(BinaryPrimitives.ReadDoubleLittleEndian(Take(8)), json);
                    break;
                case Kind.Bytes:
                    WriteBytes(type, Take(ReadLong()), json);
                    break;
                case Kind.Fixed:
                    WriteBytes(type, Take(type.Size), json);
                    break;
                case Kind.String:
                    json.WriteStringValue(ReadString());
                    break;
                case Kind.Enum:
                    json.WriteStringValue(type.Symbols[Index(type.Symbols.Length, "symbols")]);
                    break;
                case Kind.Union:
                    Write(type.Items[Index(type.Items.Length, "branches")], json, depth + 1);
                    break;
                case Kind.Record:
                    json.WriteStartObject();
                    foreach (var (name, field) in type.Fields)
                    {
                        json.WritePropertyName(name);
                        Write(field, json, depth + 1);
                    }

                    json.WriteEndObject();
                    break;
                case Kind.Array:
                    json.WriteStartArray();
                    while (NextBlock() is > 0 and var count)
                    {
                        for (var i = 0L; i < count; i++)
                            WriteElement(type.Items[0], json, depth);
                    }

                    json.WriteEndArray();
                    break;
                case Kind.Map:
                    json.WriteStartObject();
                    while (NextBlock() is > 0 and var count)
                    {
                        for (var i = 0L; i < count; i++)
                        {
                            json.WritePropertyName(ReadString());
                            Write(type.Items[0], json, depth + 1);
                        }
                    }

                    json.WriteEndObject();
                    break;
            }
        }

        private void WriteElement(AvroType type, Utf8JsonWriter json, int depth)
        {
            var before = _rest.Length;
            Write(type, json, depth + 1);
            if (_rest.Length == before && ++_empty > 100_000)
                throw new InvalidDataException("The payload has more than 100,000 elements that hold nothing.");
        }

        // The size of a block's elements, which follows a negative count, serves a reader that skips them.
        private long NextBlock()
        {
            var count = ReadLong();
            if (count >= 0)
                return count;
            ReadLong();
            return count == long.MinValue ? throw new InvalidDataException("The payload has a block without an end.") : -count;
        }

        private int Index(int count, string of)
        {
            var index = ReadLong();
            return index >= 0 && index < count ? (int)index : throw new InvalidDataException($"The payload names number {index} of {count} {of}.");
        }

        private long ReadLong()
        {
            ulong value = 0;
            for (var shift = 0; shift < 70; shift += 7)
            {
                var b = Take(1)[0];
                value |= (ulong)(b & 0x7F) << shift;
                if ((b & 0x80) == 0)
                    return (long)(value >> 1) ^ -(long)(value & 1);
            }

            throw new InvalidDataException("The payload has a number of more than 64 bits.");
        }

        private string ReadString() => Encoding.UTF8.GetString(Take(ReadLong()));

        private ReadOnlySpan<byte> Take(long length)
        {
            if (length < 0 || length > _rest.Length)
                throw new InvalidDataException("The payload ends before the value its schema describes.");
            var taken = _rest[..(int)length];
            _rest = _rest[(int)length..];
            return taken;
        }

        private static void WriteWhole(AvroType type, long value, Utf8JsonWriter json)
        {
            (long Per, string Format) ticks = type.Logical switch
            {
                "date" => (TimeSpan.TicksPerDay, "yyyy-MM-dd"),
                "timestamp-millis" => (TimeSpan.TicksPerMillisecond, "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'"),
                "timestamp-micros" => (TimeSpan.TicksPerMicrosecond, "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'"),
                "local-timestamp-millis" => (TimeSpan.TicksPerMillisecond, "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF"),
                "local-timestamp-micros" => (TimeSpan.TicksPerMicrosecond, "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF"),
                _ => default,
            };
            if (ticks.Per != 0)
            {
                // One that .NET has no date for is shown as the number it is.
                var since = (Int128)value * ticks.Per + DateTime.UnixEpoch.Ticks;
                if (since >= 0 && since <= DateTime.MaxValue.Ticks)
                {
                    json.WriteStringValue(new DateTime((long)since, DateTimeKind.Unspecified).ToString(ticks.Format, CultureInfo.InvariantCulture));
                    return;
                }
            }

            var time = type.Logical switch { "time-millis" => TimeSpan.TicksPerMillisecond, "time-micros" => TimeSpan.TicksPerMicrosecond, _ => 0L };
            if (time != 0 && value >= 0 && value < TimeSpan.TicksPerDay / time)
                json.WriteStringValue(new TimeOnly(value * time).ToString("HH:mm:ss.FFFFFFF", CultureInfo.InvariantCulture));
            else
                json.WriteNumberValue(value);
        }

        private static void WriteBytes(AvroType type, ReadOnlySpan<byte> bytes, Utf8JsonWriter json)
        {
            if (type.Logical != "decimal" || type.Scale is < 0 or > 1000)
            {
                json.WriteBase64StringValue(bytes);
                return;
            }

            var unscaled = new BigInteger(bytes, isUnsigned: false, isBigEndian: true);
            var digits = BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture).PadLeft(type.Scale + 1, '0');
            var number = type.Scale == 0 ? digits : $"{digits[..^type.Scale]}.{digits[^type.Scale..]}";
            json.WriteRawValue(unscaled.Sign < 0 ? "-" + number : number);
        }

        // JSON has no number for these.
        private static void WriteReal(double value, Utf8JsonWriter json)
        {
            if (double.IsFinite(value))
                json.WriteNumberValue(value);
            else
                json.WriteStringValue(value.ToString(CultureInfo.InvariantCulture));
        }

        private static void WriteReal(float value, Utf8JsonWriter json)
        {
            if (float.IsFinite(value))
                json.WriteNumberValue(value);
            else
                json.WriteStringValue(value.ToString(CultureInfo.InvariantCulture));
        }
    }
}
