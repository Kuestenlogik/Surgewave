namespace Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;

/// <summary>
/// Reassignment status code.
/// </summary>
public enum ReassignmentStatusCode : byte
{
    /// <summary>Not begun yet.</summary>
    Pending = 0,

    /// <summary>The new replicas are being added.</summary>
    Adding = 1,

    /// <summary>The new replicas are catching up with the leader.</summary>
    Syncing = 2,

    /// <summary>The old replicas are being removed.</summary>
    Completing = 3,

    /// <summary>Done.</summary>
    Completed = 4,

    /// <summary>Given up after an error.</summary>
    Failed = 5,

    /// <summary>Cancelled on request.</summary>
    Cancelled = 6
}
