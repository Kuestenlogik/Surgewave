// Enterprise plugin: Kuestenlogik.Surgewave.Transport.SharedMemory
// This file requires the Kuestenlogik.Surgewave.Transport.SharedMemory package.
// Install it to enable multi-client shared memory transport handling.

namespace Kuestenlogik.Surgewave.Broker.Native;

/// <summary>
/// Information about a connected shared memory client.
/// </summary>
public sealed class SharedMemoryClientInfo
{
    /// <summary>Id of the client.</summary>
    public Guid ClientId { get; init; }

    /// <summary>When it connected.</summary>
    public DateTime ConnectedAt { get; init; }

    /// <summary>How many messages it has sent.</summary>
    public long MessagesProcessed { get; init; }

    /// <summary>Whether it is still connected.</summary>
    public bool IsRunning { get; init; }
}
