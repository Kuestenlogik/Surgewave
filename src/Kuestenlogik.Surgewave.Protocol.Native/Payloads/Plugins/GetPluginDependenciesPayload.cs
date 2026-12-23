namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Wire format for GetPluginDependencies request.
/// </summary>
public readonly record struct GetPluginDependenciesRequestPayload
{
    /// <summary>Id of the package.</summary>
    public string PackageId { get; init; }

    /// <summary>Version of the package; null for the newest.</summary>
    public string? Version { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetPluginDependenciesRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new GetPluginDependenciesRequestPayload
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
/// A node in the dependency tree.
/// </summary>
public readonly record struct DependencyTreeNodePayload
{
    /// <summary>Id of the package.</summary>
    public string PackageId { get; init; }

    /// <summary>Version of it.</summary>
    public string Version { get; init; }

    /// <summary>Whether it is installed.</summary>
    public bool IsInstalled { get; init; }

    /// <summary>Whether no repository has it.</summary>
    public bool IsMissing { get; init; }

    /// <summary>Whether it needs a package that needs it.</summary>
    public bool IsCircular { get; init; }

    /// <summary>Packages it needs.</summary>
    public IReadOnlyList<DependencyTreeNodePayload> Children { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static DependencyTreeNodePayload Read(ref SurgewavePayloadReader reader)
    {
        var packageId = reader.ReadString() ?? string.Empty;
        var version = reader.ReadString() ?? string.Empty;
        var isInstalled = reader.ReadBoolean();
        var isMissing = reader.ReadBoolean();
        var isCircular = reader.ReadBoolean();

        // Read children (recursive)
        var childCount = reader.ReadInt32();
        var children = new List<DependencyTreeNodePayload>(childCount);
        for (int i = 0; i < childCount; i++)
        {
            children.Add(Read(ref reader));
        }

        return new DependencyTreeNodePayload
        {
            PackageId = packageId,
            Version = version,
            IsInstalled = isInstalled,
            IsMissing = isMissing,
            IsCircular = isCircular,
            Children = children
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteString(Version);
        writer.WriteBoolean(IsInstalled);
        writer.WriteBoolean(IsMissing);
        writer.WriteBoolean(IsCircular);

        // Write children (recursive)
        writer.WriteInt32(Children?.Count ?? 0);
        if (Children != null)
        {
            foreach (var child in Children)
            {
                child.Write(ref writer);
            }
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteString(Version);
        writer.WriteBoolean(IsInstalled);
        writer.WriteBoolean(IsMissing);
        writer.WriteBoolean(IsCircular);

        // Write children (recursive)
        writer.WriteInt32(Children?.Count ?? 0);
        if (Children != null)
        {
            foreach (var child in Children)
            {
                child.WriteTo(writer);
            }
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        int size = 2 + System.Text.Encoding.UTF8.GetByteCount(PackageId ?? "")
                 + 2 + System.Text.Encoding.UTF8.GetByteCount(Version ?? "")
                 + 1 + 1 + 1 // bools
                 + 4; // child count

        if (Children != null)
        {
            foreach (var child in Children)
            {
                size += child.EstimateSize();
            }
        }

        return size;
    }
}

/// <summary>
/// Wire format for GetPluginDependencies response.
/// </summary>
public readonly record struct GetPluginDependenciesResponsePayload
{
    /// <summary>Whether the package was found.</summary>
    public bool Found { get; init; }

    /// <summary>The package, with what it needs below it; null when it was not found.</summary>
    public DependencyTreeNodePayload? Root { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static GetPluginDependenciesResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var found = reader.ReadBoolean();
        DependencyTreeNodePayload? root = null;
        if (found)
        {
            root = DependencyTreeNodePayload.Read(ref reader);
        }

        return new GetPluginDependenciesResponsePayload
        {
            Found = found,
            Root = root
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteBoolean(Found);
        if (Found && Root.HasValue)
        {
            Root.Value.Write(ref writer);
        }
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteBoolean(Found);
        if (Found && Root.HasValue)
        {
            Root.Value.WriteTo(writer);
        }
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        int size = 1;
        if (Found && Root.HasValue)
        {
            size += Root.Value.EstimateSize();
        }
        return size;
    }
}
