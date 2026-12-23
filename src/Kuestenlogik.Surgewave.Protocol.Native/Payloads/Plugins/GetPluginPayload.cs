namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Wire format for GetPlugin request.
/// </summary>
public readonly record struct GetPluginRequestPayload
{
    /// <summary>Id of the package.</summary>
    public string PackageId { get; init; }

    /// <summary>Version of the package; null for the newest.</summary>
    public string? Version { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetPluginRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new GetPluginRequestPayload
        {
            PackageId = reader.ReadString() ?? string.Empty,
            Version = reader.ReadNullableString()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteNullableString(Version);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteNullableString(Version);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        return 2 + System.Text.Encoding.UTF8.GetByteCount(PackageId ?? "")
             + 1 + (Version != null ? 2 + System.Text.Encoding.UTF8.GetByteCount(Version) : 0);
    }
}

/// <summary>
/// Wire format for GetPlugin response.
/// </summary>
public readonly record struct GetPluginResponsePayload
{
    /// <summary>Whether the package was found.</summary>
    public bool Found { get; init; }

    /// <summary>The plugin; null when it was not found.</summary>
    public PluginInfoPayload? Plugin { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetPluginResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var found = reader.ReadBoolean();
        PluginInfoPayload? plugin = null;
        if (found)
        {
            plugin = PluginInfoPayload.Read(ref reader);
        }

        return new GetPluginResponsePayload
        {
            Found = found,
            Plugin = plugin
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteBoolean(Found);
        if (Found && Plugin.HasValue)
        {
            Plugin.Value.Write(ref writer);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteBoolean(Found);
        if (Found && Plugin.HasValue)
        {
            Plugin.Value.WriteTo(writer);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        int size = 1; // Found
        if (Found && Plugin.HasValue)
        {
            size += Plugin.Value.EstimateSize();
        }
        return size;
    }
}
