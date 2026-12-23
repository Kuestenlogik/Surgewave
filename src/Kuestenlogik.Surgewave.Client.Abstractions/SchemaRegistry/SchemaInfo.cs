namespace Kuestenlogik.Surgewave.Client.Native.Operations.Schema;

/// <summary>
/// Schema information.
/// </summary>
public record SchemaInfo
{
    /// <summary>The id of the schema, unique in the registry.</summary>
    public int Id { get; init; }

    /// <summary>The subject the schema is registered under.</summary>
    public string Subject { get; init; } = string.Empty;

    /// <summary>The version of the schema within its subject.</summary>
    public int Version { get; init; }

    /// <summary>
    /// The format of the schema: <c>AVRO</c>, <c>JSON</c>, <c>PROTOBUF</c> or another one the registry knows.
    /// </summary>
    public string SchemaType { get; init; } = "AVRO";

    /// <summary>The schema itself.</summary>
    public string SchemaString { get; init; } = string.Empty;
}
