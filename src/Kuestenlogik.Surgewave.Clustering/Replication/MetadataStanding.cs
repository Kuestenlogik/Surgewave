namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Where a broker stands with the metadata of its cluster; see <see cref="ClusterController.MetadataStanding"/>.
/// </summary>
public enum MetadataStanding
{
    /// <summary>It has started and not caught up with the metadata log, or is not registered and unfenced yet.</summary>
    CatchingUp,

    /// <summary>It follows the metadata log, or leads it, and is unfenced.</summary>
    Current,

    /// <summary>The controller has fenced it: it leads nothing, and clients are not sent to it.</summary>
    Fenced,

    /// <summary>It has not heard from a leader of the metadata log for longer than a broker's session lasts.</summary>
    CutOff,
}
