namespace Kuestenlogik.Surgewave.Control.Models.Collaboration;

/// <summary>A user who has a pipeline open.</summary>
public sealed class PresenceInfo
{
    /// <summary>Connection the user is on.</summary>
    public required string ConnectionId { get; init; }

    /// <summary>Name of the user.</summary>
    public required string UserName { get; init; }

    /// <summary>Color the user's pointer has.</summary>
    public string Color { get; set; } = "#FF0000";

    /// <summary>Where the pointer is, from the left.</summary>
    public double CursorX { get; set; }

    /// <summary>Where the pointer is, from the top.</summary>
    public double CursorY { get; set; }

    /// <summary>When the user opened the pipeline.</summary>
    public DateTimeOffset JoinedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Node the user holds; null for none.</summary>
    public string? LockedNodeId { get; set; }
}
