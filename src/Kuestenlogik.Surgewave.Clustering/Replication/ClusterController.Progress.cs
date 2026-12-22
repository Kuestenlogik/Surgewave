using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

public sealed partial class ClusterController
{
    // Of the current reign; null while another broker is the controller. A new controller has no history to go by.
    private ReplicationProgress? _progress;

    /// <summary>
    /// Whether this controller holds <paramref name="brokerId"/> to make no replication progress (#238): it leads or
    /// follows partitions with traffic, and is in sync with nobody, where others are. It is passed over for new
    /// leaderships and new replicas for as long as there is another broker for them, and keeps what it has.
    /// </summary>
    public bool IsStalled(int brokerId) => Volatile.Read(ref _progress)?.IsStalled(brokerId) ?? false;

    /// <summary>
    /// The first of <paramref name="replicas"/> that may lead, one that makes replication progress before one that does
    /// not; -1 where none may.
    /// </summary>
    private int FirstToLead(IEnumerable<int> replicas)
    {
        var stalled = -1;
        foreach (var replica in replicas)
        {
            if (!IsEligibleLeader(replica))
                continue;
            if (!IsStalled(replica))
                return replica;
            if (stalled < 0)
                stalled = replica;
        }

        return stalled;
    }

    /// <summary>Looks at the replication progress of the brokers for as long as this reign lasts.</summary>
    /// <remarks>
    /// Held to be stalled after as long as a broker may be silent before it is fenced: the leader has given the replica
    /// its lag time by then, and a broker that restarts has had that time to catch up.
    /// </remarks>
    private async Task WatchReplicationProgressAsync(CancellationToken ct)
    {
        var patience = TimeSpan.FromMilliseconds(_config.NativeSessionTimeoutMs);
        var progress = new ReplicationProgress(_clusterState, IsEligibleLeader, patience, TimeProvider.System);
        Volatile.Write(ref _progress, progress);

        try
        {
            using var timer = new PeriodicTimer(patience / 4);
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                var (stalled, recovered) = progress.Look();
                foreach (var brokerId in stalled)
                    LogBrokerStalled(brokerId, patience);
                foreach (var brokerId in recovered)
                    LogBrokerNoLongerStalled(brokerId);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // The reign is over.
        }
        finally
        {
            // Unless the next reign has begun already.
            Interlocked.CompareExchange(ref _progress, null, progress);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Broker {BrokerId} answers and makes no replication progress: for {Patience} it has been in sync with nobody on partitions with traffic, while the brokers it shares them with are in sync with others. It gets no new leaderships and replicas while there is another broker for them")]
    private partial void LogBrokerStalled(int brokerId, TimeSpan patience);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker {BrokerId} makes replication progress again, or no longer replicates")]
    private partial void LogBrokerNoLongerStalled(int brokerId);
}
