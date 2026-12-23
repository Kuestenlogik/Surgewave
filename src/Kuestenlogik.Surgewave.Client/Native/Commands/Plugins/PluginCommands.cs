using System.Text;
using Kuestenlogik.Surgewave.Client.Native.Operations.Plugins;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Plugins;

namespace Kuestenlogik.Surgewave.Client.Native.Commands.Plugins;

/// <summary>
/// Command to search for plugins in the marketplace.
/// </summary>
public sealed class SearchPluginsCommand : ISurgewaveCommand<PluginSearchResult>
{
    private readonly string _query;
    private readonly int _skip;
    private readonly int _take;

    /// <summary>Creates the command that looks for plugins, page by page. Without a query all plugins match.</summary>
    public SearchPluginsCommand(string? query = null, int skip = 0, int take = 20)
    {
        _query = query ?? string.Empty;
        _skip = skip;
        _take = take;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.SearchPlugins;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_query);
        writer.WriteInt32(_skip);
        writer.WriteInt32(_take);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() => 2 + Encoding.UTF8.GetByteCount(_query) + 4 + 4;

    /// <inheritdoc/>
    public PluginSearchResult ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode != SurgewaveErrorCode.None)
            throw new InvalidOperationException($"SearchPlugins failed: {header.ErrorCode}");

        var response = SearchPluginsResponsePayload.Read(ref reader);
        return new PluginSearchResult(
            response.Plugins.Select(ToPluginInfo).ToList(),
            response.TotalCount);
    }

    private static PluginInfo ToPluginInfo(PluginInfoPayload p) => new(
        p.PackageId,
        p.Name,
        p.Version,
        p.Description,
        p.Author,
        p.License,
        p.ProjectUrl,
        p.IconUrl,
        p.IsInstalled,
        p.InstalledVersion,
        p.DownloadCount,
        p.ConnectorTypes?.ToList() ?? [],
        p.Tags?.ToList() ?? [],
        p.AvailableVersions?.ToList() ?? [],
        p.Dependencies?.Select(d => new PluginDependency(d.Id, d.Version, d.Optional)).ToList() ?? [],
        p.IsSigned,
        p.SignerIdentity,
        p.SignerProvider);
}

/// <summary>
/// Command to get plugin details.
/// </summary>
public sealed class GetPluginCommand : ISurgewaveCommand<PluginInfo?>
{
    private readonly string _packageId;
    private readonly string? _version;

    /// <summary>Creates the command for the given version of the package, or for the latest one.</summary>
    public GetPluginCommand(string packageId, string? version = null)
    {
        _packageId = packageId;
        _version = version;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetPlugin;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_packageId);
        writer.WriteNullableString(_version);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() =>
        2 + Encoding.UTF8.GetByteCount(_packageId) + 1 + (_version != null ? 2 + Encoding.UTF8.GetByteCount(_version) : 0);

    /// <inheritdoc/>
    public PluginInfo? ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode == SurgewaveErrorCode.PluginNotFound)
            return null;

        if (header.ErrorCode != SurgewaveErrorCode.None)
            throw new InvalidOperationException($"GetPlugin failed: {header.ErrorCode}");

        var response = GetPluginResponsePayload.Read(ref reader);
        if (!response.Found || response.Plugin == null)
            return null;

        return ToPluginInfo(response.Plugin.Value);
    }

    private static PluginInfo ToPluginInfo(PluginInfoPayload p) => new(
        p.PackageId,
        p.Name,
        p.Version,
        p.Description,
        p.Author,
        p.License,
        p.ProjectUrl,
        p.IconUrl,
        p.IsInstalled,
        p.InstalledVersion,
        p.DownloadCount,
        p.ConnectorTypes?.ToList() ?? [],
        p.Tags?.ToList() ?? [],
        p.AvailableVersions?.ToList() ?? [],
        p.Dependencies?.Select(d => new PluginDependency(d.Id, d.Version, d.Optional)).ToList() ?? [],
        p.IsSigned,
        p.SignerIdentity,
        p.SignerProvider);
}

/// <summary>
/// Command to install a plugin.
/// </summary>
public sealed class InstallPluginCommand : ISurgewaveCommand<PluginInstallResult>
{
    private readonly string _packageId;
    private readonly string? _version;
    private readonly bool _includeDependencies;

    /// <summary>Creates the command for the given version of the package, or for the latest one.</summary>
    public InstallPluginCommand(string packageId, string? version = null, bool includeDependencies = true)
    {
        _packageId = packageId;
        _version = version;
        _includeDependencies = includeDependencies;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.InstallPlugin;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_packageId);
        writer.WriteNullableString(_version);
        writer.WriteBoolean(_includeDependencies);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() =>
        2 + Encoding.UTF8.GetByteCount(_packageId) + 1 + (_version != null ? 2 + Encoding.UTF8.GetByteCount(_version) : 0) + 1;

    /// <inheritdoc/>
    public PluginInstallResult ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode != SurgewaveErrorCode.None && header.ErrorCode != SurgewaveErrorCode.PluginInstallFailed)
            throw new InvalidOperationException($"InstallPlugin failed: {header.ErrorCode}");

        var response = InstallPluginResponsePayload.Read(ref reader);
        return new PluginInstallResult(
            response.IsSuccess,
            response.IsPartialSuccess,
            response.InstalledPackages.Select(p => new InstalledPackageInfo(p.PackageId, p.Version, p.WasDependency)).ToList(),
            response.Errors?.ToList() ?? []);
    }
}

/// <summary>
/// Command to uninstall a plugin.
/// </summary>
public sealed class UninstallPluginCommand : ISurgewaveCommand<PluginUninstallResult>
{
    private readonly string _packageId;
    private readonly bool _removeDependencies;

    /// <summary>Creates the command that removes the package, on request with what only it has needed.</summary>
    public UninstallPluginCommand(string packageId, bool removeDependencies = false)
    {
        _packageId = packageId;
        _removeDependencies = removeDependencies;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.UninstallPlugin;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_packageId);
        writer.WriteBoolean(_removeDependencies);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() => 2 + Encoding.UTF8.GetByteCount(_packageId) + 1;

    /// <inheritdoc/>
    public PluginUninstallResult ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode != SurgewaveErrorCode.None && header.ErrorCode != SurgewaveErrorCode.PluginUninstallFailed)
            throw new InvalidOperationException($"UninstallPlugin failed: {header.ErrorCode}");

        var response = UninstallPluginResponsePayload.Read(ref reader);
        return new PluginUninstallResult(
            response.IsSuccess,
            response.RemovedPackages?.ToList() ?? [],
            response.Error);
    }
}

/// <summary>
/// Command to list installed plugins.
/// </summary>
public sealed class ListInstalledPluginsCommand : ISurgewaveCommand<IReadOnlyList<PluginInfo>>
{
    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.ListInstalledPlugins;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer) { }

    /// <inheritdoc/>
    public int EstimateRequestSize() => 0;

    /// <inheritdoc/>
    public IReadOnlyList<PluginInfo> ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode != SurgewaveErrorCode.None)
            throw new InvalidOperationException($"ListInstalledPlugins failed: {header.ErrorCode}");

        var response = ListInstalledPluginsResponsePayload.Read(ref reader);
        return response.Plugins.Select(ToPluginInfo).ToList();
    }

    private static PluginInfo ToPluginInfo(PluginInfoPayload p) => new(
        p.PackageId,
        p.Name,
        p.Version,
        p.Description,
        p.Author,
        p.License,
        p.ProjectUrl,
        p.IconUrl,
        p.IsInstalled,
        p.InstalledVersion,
        p.DownloadCount,
        p.ConnectorTypes?.ToList() ?? [],
        p.Tags?.ToList() ?? [],
        p.AvailableVersions?.ToList() ?? [],
        p.Dependencies?.Select(d => new PluginDependency(d.Id, d.Version, d.Optional)).ToList() ?? [],
        p.IsSigned,
        p.SignerIdentity,
        p.SignerProvider);
}

/// <summary>
/// Command to get plugin dependency tree.
/// </summary>
public sealed class GetPluginDependenciesCommand : ISurgewaveCommand<DependencyTreeNode?>
{
    private readonly string _packageId;
    private readonly string? _version;

    /// <summary>Creates the command for the given version of the package, or for the latest one.</summary>
    public GetPluginDependenciesCommand(string packageId, string? version = null)
    {
        _packageId = packageId;
        _version = version;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetPluginDependencies;

    /// <inheritdoc/>
    public void WriteRequest(ref SurgewavePayloadWriter writer)
    {
        writer.WriteString(_packageId);
        writer.WriteNullableString(_version);
    }

    /// <inheritdoc/>
    public int EstimateRequestSize() =>
        2 + Encoding.UTF8.GetByteCount(_packageId) + 1 + (_version != null ? 2 + Encoding.UTF8.GetByteCount(_version) : 0);

    /// <inheritdoc/>
    public DependencyTreeNode? ReadResponse(ref SurgewavePayloadReader reader, SurgewaveResponseHeader header)
    {
        if (header.ErrorCode == SurgewaveErrorCode.PluginNotFound)
            return null;

        if (header.ErrorCode != SurgewaveErrorCode.None)
            throw new InvalidOperationException($"GetPluginDependencies failed: {header.ErrorCode}");

        var response = GetPluginDependenciesResponsePayload.Read(ref reader);
        if (!response.Found || response.Root == null)
            return null;

        return ToTreeNode(response.Root.Value);
    }

    private static DependencyTreeNode ToTreeNode(DependencyTreeNodePayload node) => new(
        node.PackageId,
        node.Version,
        node.IsInstalled,
        node.IsMissing,
        node.IsCircular,
        node.Children?.Select(ToTreeNode).ToList() ?? []);
}
