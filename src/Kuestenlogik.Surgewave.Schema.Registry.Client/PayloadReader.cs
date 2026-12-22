using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;

namespace Kuestenlogik.Surgewave.Schema.Registry.Client;

/// <summary>
/// Turns the payloads of one schema type into JSON, for something that shows them and knows no type of theirs.
/// </summary>
public interface IPayloadDecoder
{
    /// <summary>The schema type it decodes, as the registry names it: <c>AVRO</c>, <c>JSON</c>, <c>MSGPACK</c>.</summary>
    string SchemaType { get; }

    /// <summary>Decodes a payload, which is a record's bytes without the header that names the schema.</summary>
    /// <param name="schema">The schema it was written with.</param>
    /// <param name="payload">The bytes behind the header.</param>
    /// <returns>The payload as JSON.</returns>
    /// <exception cref="InvalidDataException">The payload is not one of the schema.</exception>
    string DecodeToJson(SchemaInfo schema, ReadOnlyMemory<byte> payload);
}

/// <summary>Decodes payloads of the type <c>JSON</c>, which are JSON already.</summary>
public sealed class JsonPayloadDecoder : IPayloadDecoder
{
    /// <inheritdoc/>
    public string SchemaType => "JSON";

    /// <inheritdoc/>
    public string DecodeToJson(SchemaInfo schema, ReadOnlyMemory<byte> payload) =>
        PayloadReader.AsJson(payload) ?? throw new InvalidDataException("The payload is not JSON.");
}

/// <summary>What a record's key or value says.</summary>
/// <param name="Json">It as JSON; null where it could not be decoded.</param>
/// <param name="Schema">The schema it was written with; null for one that names none, or one the registry does not have.</param>
/// <param name="Error">Why <paramref name="Json"/> is null; null for a payload that is JSON, or was decoded to it.</param>
public sealed record DecodedPayload(string? Json, SchemaInfo? Schema, string? Error);

/// <summary>
/// Reads the keys and values of records as JSON by the schemas they name in the registry (#62). For tools that show
/// what is in a topic; an application that knows its types reads them with a deserializer of its format.
/// </summary>
/// <param name="registry">Where the schemas are looked up.</param>
/// <param name="decoders">
/// One for each schema type besides JSON, from the packages of the formats: <c>AvroPayloadDecoder</c>,
/// <c>MessagePackPayloadDecoder</c>, or one of your own.
/// </param>
public sealed class PayloadReader(ISchemaRegistryOperations registry, params IEnumerable<IPayloadDecoder> decoders)
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly Dictionary<string, IPayloadDecoder> _decoders = Indexed(decoders);

    /// <summary>Reads a key or value. What cannot be decoded is an answer too and not an exception; a registry that cannot be reached is one.</summary>
    /// <param name="data">The bytes of the key or value, with their header.</param>
    /// <param name="cancellationToken">Cancels the look at the registry.</param>
    public async ValueTask<DecodedPayload> ReadAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (data.Length < SchemaRegistryWireFormat.HeaderSize || data.Span[0] != SchemaRegistryWireFormat.MagicByte)
        {
            var json = AsJson(data);
            return new DecodedPayload(json, null, json is null ? "The payload names no schema and is not JSON." : null);
        }

        var id = SchemaRegistryWireFormat.ReadSchemaId(data.Span);
        if (await registry.GetSchemaByIdAsync(id, cancellationToken).ConfigureAwait(false) is not { } schema)
            return new DecodedPayload(null, null, $"The registry has no schema with the id {id}.");
        if (!_decoders.TryGetValue(schema.SchemaType, out var decoder))
            return new DecodedPayload(null, schema, $"There is no decoder for the schema type {schema.SchemaType}.");

        try
        {
            return new DecodedPayload(decoder.DecodeToJson(schema, data[SchemaRegistryWireFormat.HeaderSize..]), schema, null);
        }
        catch (InvalidDataException ex)
        {
            return new DecodedPayload(null, schema, ex.Message);
        }
    }

    internal static string? AsJson(ReadOnlyMemory<byte> payload)
    {
        try
        {
            using var _ = JsonDocument.Parse(payload);
            return StrictUtf8.GetString(payload.Span);
        }
        catch (Exception ex) when (ex is JsonException or DecoderFallbackException)
        {
            return null;
        }
    }

    private static Dictionary<string, IPayloadDecoder> Indexed(IEnumerable<IPayloadDecoder> decoders)
    {
        ArgumentNullException.ThrowIfNull(decoders);
        var byType = new Dictionary<string, IPayloadDecoder>(StringComparer.OrdinalIgnoreCase) { ["JSON"] = new JsonPayloadDecoder() };
        foreach (var decoder in decoders)
            byType[decoder.SchemaType] = decoder;
        return byType;
    }
}
