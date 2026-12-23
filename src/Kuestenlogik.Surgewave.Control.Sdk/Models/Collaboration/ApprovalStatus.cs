namespace Kuestenlogik.Surgewave.Control.Models.Collaboration;

/// <summary>What became of a request.</summary>
public enum ApprovalStatus
{
    /// <summary>Nobody has decided yet.</summary>
    Pending,

    /// <summary>The pipeline may run.</summary>
    Approved,

    /// <summary>The pipeline may not run as it is.</summary>
    Rejected
}
