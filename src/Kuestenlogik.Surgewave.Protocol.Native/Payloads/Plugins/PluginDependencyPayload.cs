namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Wire format for plugin dependency information.
/// </summary>
public readonly record struct PluginDependencyPayload
{
    /// <summary>Id of the package it needs.</summary>
    public string Id { get; init; }

    /// <summary>Versions that will do.</summary>
    public string Version { get; init; }

    /// <summary>Whether it works without.</summary>
    public bool Optional { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static PluginDependencyPayload Read(ref SurgewavePayloadReader reader)
    {
        return new PluginDependencyPayload
        {
            Id = reader.ReadString() ?? string.Empty,
            Version = reader.ReadString() ?? "*",
            Optional = reader.ReadBoolean()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(Id);
        writer.WriteString(Version);
        writer.WriteBoolean(Optional);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(Id);
        writer.WriteString(Version);
        writer.WriteBoolean(Optional);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        return 2 + System.Text.Encoding.UTF8.GetByteCount(Id ?? "")
             + 2 + System.Text.Encoding.UTF8.GetByteCount(Version ?? "")
             + 1; // boolean
    }
}
