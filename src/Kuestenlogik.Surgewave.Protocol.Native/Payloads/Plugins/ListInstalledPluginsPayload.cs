namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Wire format for ListInstalledPlugins request.
/// Empty request - no parameters needed.
/// </summary>
public readonly record struct ListInstalledPluginsRequestPayload
{
    /// <summary>Reads it from the reader's position on.</summary>
    public static ListInstalledPluginsRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new ListInstalledPluginsRequestPayload();
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        // No data to write
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        // No data to write
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize() => 0;
}

/// <summary>
/// Wire format for ListInstalledPlugins response.
/// </summary>
public readonly record struct ListInstalledPluginsResponsePayload
{
    /// <summary>The plugins.</summary>
    public IReadOnlyList<PluginInfoPayload> Plugins { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static ListInstalledPluginsResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var count = reader.ReadInt32();
        var plugins = new List<PluginInfoPayload>(count);
        for (int i = 0; i < count; i++)
        {
            plugins.Add(PluginInfoPayload.Read(ref reader));
        }

        return new ListInstalledPluginsResponsePayload
        {
            Plugins = plugins
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteInt32(Plugins?.Count ?? 0);
        if (Plugins != null)
        {
            foreach (var plugin in Plugins)
            {
                plugin.Write(ref writer);
            }
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteInt32(Plugins?.Count ?? 0);
        if (Plugins != null)
        {
            foreach (var plugin in Plugins)
            {
                plugin.WriteTo(writer);
            }
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        int size = 4;
        if (Plugins != null)
        {
            foreach (var plugin in Plugins)
            {
                size += plugin.EstimateSize();
            }
        }
        return size;
    }
}
