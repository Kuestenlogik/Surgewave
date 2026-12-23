namespace Kuestenlogik.Surgewave.Control.Models.Collaboration;

/// <summary>A comment on a pipeline.</summary>
public sealed class PipelineComment
{
    /// <summary>Id it is known by.</summary>
    public string Id { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>Id of the pipeline.</summary>
    public required string PipelineId { get; init; }

    /// <summary>Node it is about; null when it is about something else.</summary>
    public string? NodeId { get; init; }

    /// <summary>Connection it is about; null when it is about something else.</summary>
    public string? ConnectionId { get; init; }

    /// <summary>Who wrote it.</summary>
    public required string Author { get; init; }

    /// <summary>What it says.</summary>
    public required string Text { get; set; }

    /// <summary>When it was written.</summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Whether it is settled.</summary>
    public bool Resolved { get; set; }
}
