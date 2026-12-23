namespace Kuestenlogik.Surgewave.Broker.KeyValue;

/// <summary>
/// Operation type for a KV entry.
/// </summary>
public enum KvOperation : byte
{
    /// <summary>A value was written.</summary>
    Put = 0,

    /// <summary>The key was deleted; its history stays.</summary>
    Delete = 1,

    /// <summary>The key was deleted with its history.</summary>
    Purge = 2,
}
