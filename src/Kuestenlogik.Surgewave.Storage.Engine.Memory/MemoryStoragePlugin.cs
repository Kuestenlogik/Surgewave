using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Surgewave.Storage.Engine.Memory;

/// <summary>
/// Built-in storage engine plugin for in-memory storage.
/// </summary>
public sealed class MemoryStoragePlugin : IStorageEnginePlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Storage.Memory";

    /// <inheritdoc/>
    public string DisplayName => "Memory Storage";

    /// <inheritdoc/>
    public string StorageEngineName => "memory";

    /// <inheritdoc/>
    public IReadOnlyList<string> SupportedModes { get; } = ["memory"];

    /// <inheritdoc/>
    public ILogSegmentFactory CreateFactory(string storageEngine, IConfiguration configuration)
        => new MemoryLogSegmentFactory();
}

/// <summary>
/// Built-in storage engine plugin for zero-copy memory storage.
/// </summary>
public sealed class ZeroCopyMemoryStoragePlugin : IStorageEnginePlugin
{
    /// <inheritdoc/>
    public string FeatureId => "Surgewave.Storage.ZeroCopyMemory";

    /// <inheritdoc/>
    public string DisplayName => "Zero-Copy Memory Storage";

    /// <inheritdoc/>
    public string StorageEngineName => "zerocopy-memory";

    /// <inheritdoc/>
    public IReadOnlyList<string> SupportedModes { get; } = ["zerocopy-memory"];

    /// <inheritdoc/>
    public ILogSegmentFactory CreateFactory(string storageEngine, IConfiguration configuration)
        => ZeroCopyMemoryLogSegmentFactory.Create();
}
