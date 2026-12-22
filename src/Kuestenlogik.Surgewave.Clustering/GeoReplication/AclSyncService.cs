using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// Takes over the access rules of the remote cluster, on every broker, since each keeps its own. A rule that goes there
/// goes here, if it came over the link; one that was here before stays.
/// </summary>
public sealed partial class AclSyncService(ClusterLink link, IClusterLinkAcls acls, ILogger logger)
{
    private readonly ILogger _logger = logger;
    private readonly HashSet<RemoteAcl> _taken = [];

    /// <summary>Compares the rules and changes what differs. The number added and removed.</summary>
    public async Task<int> SyncAsync(CancellationToken cancellationToken)
    {
        var theirs = (await link.Remote.AclsAsync(cancellationToken).ConfigureAwait(false)).ToHashSet();
        var added = 0;
        foreach (var acl in theirs.Where(a => !_taken.Contains(a) && acls.Add(a)).ToList())
        {
            _taken.Add(acl);
            added++;
        }

        var gone = _taken.Where(a => !theirs.Contains(a)).ToList();
        foreach (var acl in gone)
        {
            acls.Remove(acl);
            _taken.Remove(acl);
        }

        if (added + gone.Count > 0)
            LogAclsTaken(added, gone.Count, LogSanitizer.Sanitize(link.LinkId));
        return added + gone.Count;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "{Added} ACLs added and {Removed} removed over link {LinkId}")]
    private partial void LogAclsTaken(int added, int removed, string linkId);
}
