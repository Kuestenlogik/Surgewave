namespace Kuestenlogik.Surgewave.Streams.InteractiveQueries;

/// <summary>
/// Optional interface for state stores that support direct raw byte access.
/// Avoids reflection overhead in RemoteQueryServer.
/// </summary>
public interface IRawByteStore
{
    /// <summary>The serialized value of the given serialized key, or <c>null</c> if the store has none.</summary>
    byte[]? GetRaw(byte[] keyBytes);

    /// <summary>The serialized entries from one key to the other, both included.</summary>
    List<(byte[] key, byte[] value)> RangeRaw(byte[] fromBytes, byte[] toBytes);

    /// <summary>All entries, serialized.</summary>
    List<(byte[] key, byte[] value)> AllRaw();
}
