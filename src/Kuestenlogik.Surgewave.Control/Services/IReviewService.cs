using Kuestenlogik.Surgewave.Control.Models.Marketplace;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// Service for managing connector ratings and reviews. Backed by the
/// Marketplace HTTP service at <c>Surgewave:Marketplace:BaseUrl</c> — see
/// <c>MarketplaceReviewService</c>. The connector id is part of every
/// mutating call so the route can address the correct per-package file
/// without a server-side index lookup.
/// </summary>
public interface IReviewService
{
    /// <summary>The reviews of a connector.</summary>
    Task<IReadOnlyList<ConnectorReview>> GetReviewsAsync(string connectorId);

    /// <summary>How a connector was rated on the whole.</summary>
    Task<ConnectorRatingSummary> GetRatingSummaryAsync(string connectorId);

    /// <summary>Adds a review.</summary>
    Task<ConnectorReview> SubmitReviewAsync(ConnectorReview review);

    /// <summary>Changes a review.</summary>
    Task UpdateReviewAsync(string connectorId, string reviewId, int rating, string? title, string? comment, List<string>? tags);

    /// <summary>Deletes a review.</summary>
    Task DeleteReviewAsync(string connectorId, string reviewId);

    /// <summary>Counts a reader who found the review helpful.</summary>
    Task MarkHelpfulAsync(string connectorId, string reviewId);

    /// <summary>The connectors with the best ratings.</summary>
    Task<IReadOnlyList<ConnectorRatingSummary>> GetTopRatedAsync(int limit = 10);
}
