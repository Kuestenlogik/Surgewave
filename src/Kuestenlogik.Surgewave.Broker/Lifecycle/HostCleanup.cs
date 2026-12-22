using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker.Lifecycle;

/// <summary>
/// Stops the services of a broker once its host has stopped, one after the other in the order they were
/// given (#311). This is the one place that decides that order.
/// </summary>
/// <remarks>
/// Several of these services are created by the container, which disposes them again when the host is disposed: a factory's
/// result belongs to the container, and it stops them in the reverse order of their creation, which nobody chose. The host
/// is disposed after this cleanup, so the container finds each of them stopped, and a second dispose does nothing.
/// A service that fails to stop is reported and does not keep the ones after it, and the logs they write, from being
/// stopped.
/// </remarks>
internal sealed class HostCleanup(ILogger logger)
{
    private readonly List<(string Name, Func<ValueTask> Stop)> _services = [];

    /// <summary>Stops <paramref name="service"/> after those given before; null is a part this broker runs without.</summary>
    public HostCleanup Then(IAsyncDisposable? service)
    {
        if (service is not null)
            _services.Add((service.GetType().Name, service.DisposeAsync));
        return this;
    }

    /// <inheritdoc cref="Then(IAsyncDisposable?)"/>
    public HostCleanup ThenDispose(IDisposable? service)
    {
        if (service is not null)
        {
            _services.Add((service.GetType().Name, () =>
            {
                service.Dispose();
                return ValueTask.CompletedTask;
            }));
        }

        return this;
    }

    /// <summary>Stops the services. True when every one of them stopped without a failure.</summary>
    public async Task<bool> RunAsync()
    {
        var clean = true;
        foreach (var (name, stop) in _services)
        {
            try
            {
                await stop().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                clean = false;
                logger.LogError(ex, "Stopping {Service} failed; the services after it are stopped all the same", name);
            }
        }

        _services.Clear();
        return clean;
    }
}
