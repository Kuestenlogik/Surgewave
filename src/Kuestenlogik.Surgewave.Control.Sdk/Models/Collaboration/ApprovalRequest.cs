namespace Kuestenlogik.Surgewave.Control.Models.Collaboration;

/// <summary>A request to approve a pipeline.</summary>
public sealed class ApprovalRequest
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Who asks.</summary>
    public required string RequestedBy { get; init; }

    /// <summary>What they say about it.</summary>
    public string? Message { get; init; }

    /// <summary>What became of the request.</summary>
    public ApprovalStatus Status { get; set; } = ApprovalStatus.Pending;

    /// <summary>Who decided; null while nobody has.</summary>
    public string? ReviewedBy { get; set; }

    /// <summary>When it was asked.</summary>
    public DateTimeOffset RequestedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>When it was decided; null while it is not.</summary>
    public DateTimeOffset? ReviewedAt { get; set; }
}
