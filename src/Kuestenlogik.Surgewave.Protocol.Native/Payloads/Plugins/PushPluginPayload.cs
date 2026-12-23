namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Notification payload sent from broker to workers when a plugin is installed.
/// Workers use the plugin ID and version to pull the package via REST.
/// </summary>
public readonly record struct PushPluginNotificationPayload
{
    /// <summary>Id of the plugin.</summary>
    public string PluginId { get; init; }

    /// <summary>Version of it.</summary>
    public string Version { get; init; }

    /// <summary>SHA-256 of the package.</summary>
    public string Sha256 { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static PushPluginNotificationPayload Read(ref SurgewavePayloadReader reader)
    {
        return new PushPluginNotificationPayload
        {
            PluginId = reader.ReadString() ?? string.Empty,
            Version = reader.ReadString() ?? string.Empty,
            Sha256 = reader.ReadString() ?? string.Empty
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(PluginId);
        writer.WriteString(Version);
        writer.WriteString(Sha256);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(PluginId);
        writer.WriteString(Version);
        writer.WriteString(Sha256);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        return 2 + System.Text.Encoding.UTF8.GetByteCount(PluginId ?? "")
             + 2 + System.Text.Encoding.UTF8.GetByteCount(Version ?? "")
             + 2 + System.Text.Encoding.UTF8.GetByteCount(Sha256 ?? "");
    }
}
