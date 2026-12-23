namespace Kuestenlogik.Surgewave.Marketplace.Models;

/// <summary>
/// Server-side representation of a connector review. Mirrors the JSON shape
/// of <c>Kuestenlogik.Surgewave.Control.Models.Marketplace.ConnectorReview</c>
/// — the Control UI binds this contract over HTTP via its own model class
/// (intentional duplication; the HTTP boundary is the contract, not a shared
/// assembly).
/// </summary>
public sealed class ConnectorReview
{
    /// <summary>The id of the review.</summary>
    public string Id { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>The connector that is reviewed.</summary>
    public required string ConnectorId { get; init; }

    /// <summary>Who wrote the review.</summary>
    public required string Author { get; init; }

    /// <summary>The number of stars, from 1 to 5.</summary>
    public required int Rating { get; init; }

    /// <summary>The headline of the review.</summary>
    public string? Title { get; init; }

    /// <summary>The text of the review.</summary>
    public string? Comment { get; init; }

    /// <summary>When the review was written.</summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>When the review was last changed, or <c>null</c> if it never was.</summary>
    public DateTimeOffset? UpdatedAt { get; set; }

    /// <summary>How many readers found the review helpful.</summary>
    public int HelpfulCount { get; set; }

    /// <summary>The tags the author has put on the review.</summary>
    public List<string> Tags { get; init; } = [];
}

/// <summary>
/// Aggregated rating snapshot — server returns these from the top-rated
/// endpoint and the per-package summary endpoint so the UI doesn't have to
/// download the full review list just to render a star strip.
/// </summary>
public sealed class ConnectorRatingSummary
{
    /// <summary>The connector that was rated.</summary>
    public required string ConnectorId { get; init; }

    /// <summary>The average number of stars.</summary>
    public double AverageRating { get; init; }

    /// <summary>The number of reviews.</summary>
    public int TotalReviews { get; init; }

    /// <summary>How many reviews gave one star, two stars and so on up to five.</summary>
    public int[] StarDistribution { get; init; } = new int[5];

    /// <summary>The tags that reviews use most.</summary>
    public List<string> TopTags { get; init; } = [];
}
