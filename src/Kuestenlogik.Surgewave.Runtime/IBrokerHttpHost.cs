using Kuestenlogik.Surgewave.Broker;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Runtime;

/// <summary>
/// What serves an embedded broker over HTTP. The endpoints and the broker share one container, so it makes the services
/// and owns them.
/// </summary>
internal interface IBrokerHttpHost : IAsyncDisposable
{
    /// <summary>The services of the broker, with those of its API.</summary>
    IServiceProvider Services { get; }

    /// <summary>Where REST and the health probes are; null before <see cref="StartAsync"/>.</summary>
    Uri? RestAddress { get; }

    /// <summary>Where gRPC is; null before <see cref="StartAsync"/>.</summary>
    Uri? GrpcAddress { get; }

    /// <summary>Binds the endpoints. A port that is taken fails it.</summary>
    Task StartAsync(CancellationToken cancellationToken);

    /// <summary>Ends the endpoints; the services stay until they are disposed.</summary>
    Task StopAsync();
}

/// <summary>Makes an <see cref="IBrokerHttpHost"/> for the broker whose services these are.</summary>
/// <param name="services">Everything the broker consists of.</param>
/// <param name="config">The configuration of the broker.</param>
/// <param name="configuration">The configuration its parts read, in the section <c>Surgewave</c>.</param>
/// <param name="loggerFactory">Where the host of the broker logs.</param>
internal delegate IBrokerHttpHost BrokerHttpHostFactory(
    IServiceCollection services, BrokerConfig config, IConfiguration configuration, ILoggerFactory loggerFactory);
