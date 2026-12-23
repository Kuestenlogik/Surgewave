namespace Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

/// <summary>
/// Wire format for UninstallPlugin request.
/// </summary>
public readonly record struct UninstallPluginRequestPayload
{
    /// <summary>Id of the package.</summary>
    public string PackageId { get; init; }

    /// <summary>Whether to remove what nothing else needs any more.</summary>
    public bool RemoveDependencies { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static UninstallPluginRequestPayload Read(ref SurgewavePayloadReader reader)
    {
        return new UninstallPluginRequestPayload
        {
            PackageId = reader.ReadString() ?? string.Empty,
            RemoveDependencies = reader.ReadBoolean()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteBoolean(RemoveDependencies);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteString(PackageId);
        writer.WriteBoolean(RemoveDependencies);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        return 2 + System.Text.Encoding.UTF8.GetByteCount(PackageId ?? "") + 1;
    }
}

/// <summary>
/// Wire format for UninstallPlugin response.
/// </summary>
public readonly record struct UninstallPluginResponsePayload
{
    /// <summary>Whether it worked.</summary>
    public bool IsSuccess { get; init; }

    /// <summary>Packages that were removed.</summary>
    public IReadOnlyList<string> RemovedPackages { get; init; }

    /// <summary>Why it failed; null when it did not.</summary>
    public string? Error { get; init; }

    /// <summary>Reads it from the reader's position on.</summary>
    public static UninstallPluginResponsePayload Read(ref SurgewavePayloadReader reader)
    {
        var isSuccess = reader.ReadBoolean();

        var count = reader.ReadInt32();
        var removedPackages = new List<string>(count);
        for (int i = 0; i < count; i++)
        {
            removedPackages.Add(reader.ReadString() ?? string.Empty);
        }

        return new UninstallPluginResponsePayload
        {
            IsSuccess = isSuccess,
            RemovedPackages = removedPackages,
            Error = reader.ReadNullableString()
        };
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void Write(ref SurgewavePayloadWriter writer)
    {
        writer.WriteBoolean(IsSuccess);

        writer.WriteInt32(RemovedPackages?.Count ?? 0);
        if (RemovedPackages != null)
        {
            foreach (var pkg in RemovedPackages)
            {
                writer.WriteString(pkg);
            }
        }

        writer.WriteNullableString(Error);
    }

    /// <summary>Writes it at the writer's position.</summary>
    public void WriteTo(IPayloadWriter writer)
    {
        writer.WriteBoolean(IsSuccess);

        writer.WriteInt32(RemovedPackages?.Count ?? 0);
        if (RemovedPackages != null)
        {
            foreach (var pkg in RemovedPackages)
            {
                writer.WriteString(pkg);
            }
        }

        writer.WriteNullableString(Error);
    }

    /// <summary>How many bytes it takes once written.</summary>
    public int EstimateSize()
    {
        int size = 1 + 4; // bool + count

        if (RemovedPackages != null)
        {
            foreach (var pkg in RemovedPackages)
            {
                size += 2 + System.Text.Encoding.UTF8.GetByteCount(pkg ?? "");
            }
        }

        size += 1 + (Error != null ? 2 + System.Text.Encoding.UTF8.GetByteCount(Error) : 0);

        return size;
    }
}
