namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Well-known storage engine names. Plugins can register additional engines.
/// </summary>
public static class StorageEngines
{
    /// <summary>Segments in files, written through the page cache.</summary>
    public const string File = "file";

    /// <summary>Segments in memory, gone when the broker stops.</summary>
    public const string Memory = "memory";

    /// <summary>Segments in files, written through the write-ahead log without copying.</summary>
    public const string ZeroCopyWal = "zerocopy-wal";

    /// <summary>Segments in memory, read without copying.</summary>
    public const string ZeroCopyMemory = "zerocopy-memory";

    /// <summary>Segments in an object store.</summary>
    public const string ObjectStore = "objectstore";
}
