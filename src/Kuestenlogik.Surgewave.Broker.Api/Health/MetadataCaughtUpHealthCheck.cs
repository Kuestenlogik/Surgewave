using Kuestenlogik.Surgewave.Clustering.Replication;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Kuestenlogik.Surgewave.Broker.Health;

/// <summary>
/// Unhealthy until the broker has caught up with its metadata log (#250) and the controller has registered it
/// (#271): until then it accepts no client and answers no API request, so a readiness probe must not send it traffic.
/// A broker that cannot reach a quorum stays here. Unhealthy again when the broker is fenced, or has not heard from the
/// leader of the metadata log for as long as the controller waits before it fences a broker (#263): what it would answer
/// is what the cluster decided before that.
/// </summary>
public sealed class MetadataCaughtUpHealthCheck : IHealthCheck
{
    private readonly ClusterController _controller;

    /// <summary>Creates the check over the controller whose metadata log it watches.</summary>
    public MetadataCaughtUpHealthCheck(ClusterController controller)
    {
        _controller = controller;
    }

    /// <inheritdoc/>
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(_controller.MetadataStanding switch
        {
            MetadataStanding.Current => HealthCheckResult.Healthy(
                "The broker has caught up with the metadata log, is registered and unfenced."),
            MetadataStanding.Fenced => HealthCheckResult.Unhealthy(
                "The controller has fenced this broker."),
            MetadataStanding.CutOff => HealthCheckResult.Unhealthy(
                "The broker has not heard from the leader of the metadata log for longer than its session lasts."),
            _ => HealthCheckResult.Unhealthy(
                "The broker has not caught up with the metadata log yet, or the controller has not registered and unfenced it yet."),
        });
}
