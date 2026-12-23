using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Surgewave.Storage.Engine.FileSystem;

/// <summary>
/// Built-in storage engine plugin for file-based storage.
/// </summary>
public sealed class FileStoragePlugin : IStorageEnginePlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Storage.File";

    /// <inheritdoc/>
    public string DisplayName => "File Storage";

    /// <inheritdoc/>
    public string StorageEngineName => "file";

    /// <inheritdoc/>
    public IReadOnlyList<string> SupportedModes { get; } = ["file", "zerocopy-wal"];

    /// <inheritdoc/>
    public ILogSegmentFactory CreateFactory(string storageEngine, IConfiguration configuration)
        => FileLogSegmentFactory.Create(useMmap: true);
}
