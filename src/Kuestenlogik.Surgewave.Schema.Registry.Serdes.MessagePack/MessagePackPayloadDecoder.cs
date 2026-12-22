using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;
using Kuestenlogik.Surgewave.Schema.Registry.Client;
using MessagePack;

namespace Kuestenlogik.Surgewave.Schema.Registry.Serdes.MessagePack;

/// <summary>Turns MessagePack payloads into JSON. They describe themselves: the schema is not needed.</summary>
public sealed class MessagePackPayloadDecoder : IPayloadDecoder
{
    // What is shown may come from anyone who can write to the topic.
    private static readonly MessagePackSerializerOptions Options =
        MessagePackSerializerOptions.Standard.WithSecurity(MessagePackSecurity.UntrustedData);

    /// <inheritdoc/>
    public string SchemaType => "MSGPACK";

    /// <inheritdoc/>
    public string DecodeToJson(SchemaInfo schema, ReadOnlyMemory<byte> payload)
    {
        try
        {
            return MessagePackSerializer.ConvertToJson(payload, Options);
        }
        catch (MessagePackSerializationException ex)
        {
            throw new InvalidDataException("The payload is not MessagePack.", ex);
        }
    }
}
