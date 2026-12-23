using Kuestenlogik.Surgewave.Client.Security;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;

namespace Confluent.Kafka.Internal;

/// <summary>
/// The Surgewave client behind a producer, a consumer or an admin client. It connects when it is first needed, not in
/// the builder: Confluent's <c>Build()</c> returns without a broker, and clients are built where nobody expects to wait
/// for one, in a dependency injection container say (#242).
/// </summary>
internal sealed class Connection : IAsyncDisposable
{
    private readonly SurgewaveClientBuilder _builder;
    private readonly CancellationTokenSource _disposing = new();
    private readonly Lock _gate = new();
    private Task<ISurgewaveClient>? _client;
    private bool _disposed;

    public Connection(ClientConfig config)
    {
        var bootstrapServers = config.BootstrapServers
            ?? throw new ArgumentException("BootstrapServers must be set");

        _builder = SurgewaveClient.Create(bootstrapServers);
        if (config.ClientId is not null)
            _builder.WithClientId(config.ClientId);
        if (config.SocketConnectionSetupTimeoutMs is { } timeout)
            _builder.WithConnectTimeout(TimeSpan.FromMilliseconds(timeout));

        if (config.SecurityProtocol is SecurityProtocol.SaslPlaintext or SecurityProtocol.SaslSsl
            && SaslOptions.From(config.GetOrDefault("sasl.mechanism"), config.SaslUsername, config.SaslPassword) is { } user)
            _builder.WithSasl(user.Mechanism, user.Username, user.Password);

        _builder = config.SurgewaveProtocol?.ToLowerInvariant() switch
        {
            "surgewave" => _builder.UseSurgewaveProtocol(),
            "kafka" => _builder.UseKafkaProtocol(),
            _ => _builder.UseAutoDetect()
        };
    }

    /// <summary>
    /// The connected client. All callers share one attempt, which goes on when one of them stops waiting; after a
    /// failed one the next caller starts another.
    /// </summary>
    public Task<ISurgewaveClient> ClientAsync()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_client is null || _client.IsFaulted || _client.IsCanceled)
            {
                var stop = _disposing.Token;
                _client = Task.Run(() => _builder.BuildAsync(stop), stop);
            }
            return _client;
        }
    }

    public async ValueTask DisposeAsync()
    {
        lock (_gate)
        {
            if (_disposed)
                return;
            _disposed = true;
        }

        await _disposing.CancelAsync().ConfigureAwait(false);
        if (_client is { } connecting)
        {
            await ((Task)connecting).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (connecting.IsCompletedSuccessfully)
                await (await connecting.ConfigureAwait(false)).DisposeAsync().ConfigureAwait(false);
        }
        _disposing.Dispose();
    }

    /// <summary>
    /// What Confluent.Kafka calls a failure. A broker that cannot be reached is not fatal: it may come back, and the
    /// client goes on with it.
    /// </summary>
    public static Error ToError(Exception exception)
    {
        for (var cause = exception; cause is not null; cause = cause.InnerException)
        {
            if (cause is BrokerConnectionException or SocketException)
                return new Error(ErrorCode.Local_AllBrokersDown, exception.Message);
        }
        return new Error(ErrorCode.Local_Fatal, exception.Message, true);
    }
}
