using Kuestenlogik.Surgewave.Clustering.Replication;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>Whether the broker of this host answers its clients.</summary>
internal sealed class SurgewaveBrokerHealthCheck(SurgewaveBrokerHostedService broker) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
        => Task.FromResult(broker.Surgewave switch
        {
            null => HealthCheckResult.Unhealthy("The broker is not running."),
            { IsClusterEnabled: false } => HealthCheckResult.Healthy("The broker answers its clients."),
            { MetadataStanding: MetadataStanding.Current } => HealthCheckResult.Healthy(
                "The broker has caught up with the metadata log, is registered and unfenced."),
            { MetadataStanding: MetadataStanding.Fenced } => HealthCheckResult.Unhealthy("The controller has fenced this broker."),
            { MetadataStanding: MetadataStanding.CutOff } => HealthCheckResult.Unhealthy(
                "The broker has not heard from the leader of the metadata log for longer than its session lasts."),
            _ => HealthCheckResult.Unhealthy("The broker has not caught up with the metadata log yet."),
        });
}
