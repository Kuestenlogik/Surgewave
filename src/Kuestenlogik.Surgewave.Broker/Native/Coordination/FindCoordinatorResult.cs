using Kuestenlogik.Surgewave.Core;

namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>The broker that coordinates a group or transactional id.</summary>
public record FindCoordinatorResult
{
    /// <summary>Why it failed; 0 when it did not.</summary>
    public ushort ErrorCode { get; init; }

    /// <summary>Id of the coordinator.</summary>
    public int CoordinatorId { get; init; }

    /// <summary>Host of the coordinator.</summary>
    public string Host { get; init; } = "";

    /// <summary>Port of the coordinator.</summary>
    public int Port { get; init; }
}
