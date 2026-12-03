using Kuestenlogik.Surgewave.Clustering.Cluster;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// The directory id a node of the metadata log's quorum is named with (#347).
/// </summary>
/// <remarks>
/// A voter that was added with a directory id has it in the voter set of the log. A voter of the configuration, or
/// one that was added before its broker registered with a directory, has the zero id there; it is named with the
/// id of the log directory its broker registered with, as an observer is.
/// </remarks>
public static class VoterDirectories
{
    /// <summary>
    /// The directory id of <paramref name="nodeId"/>: the one in <paramref name="voters"/> where that names one,
    /// else the one its broker registered with, else the zero id.
    /// </summary>
    public static Guid Of(RaftConfiguration? voters, ClusterState cluster, int nodeId)
    {
        ArgumentNullException.ThrowIfNull(cluster);

        if (voters is not null)
        {
            foreach (var voter in voters.Voters)
            {
                if (voter.NodeId == nodeId && voter.DirectoryId != Guid.Empty)
                    return voter.DirectoryId;
            }
        }

        return cluster.GetBroker(nodeId)?.DirectoryId ?? Guid.Empty;
    }
}
