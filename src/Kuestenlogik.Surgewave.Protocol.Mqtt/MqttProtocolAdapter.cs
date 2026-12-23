using System.Buffers;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;
using MQTTnet.Server;

namespace Kuestenlogik.Surgewave.Protocol.Mqtt;

/// <summary>
/// MQTT protocol adapter that bridges MQTT publish/subscribe to Surgewave topics
/// using MQTTnet's embedded server. Runs as a hosted service, listening on a
/// configurable TCP port (default 1883). Disabled by default -- enable via
/// Surgewave:Mqtt:Enabled=true.
/// </summary>
public sealed class MqttProtocolAdapter : BackgroundService
{
    private readonly MqttConfig _config;
    private readonly IPayloadProducer _producer;
    private readonly ILogger<MqttProtocolAdapter> _logger;
    private readonly TaskCompletionSource _listening = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private MqttServer? _mqttServer;
    private int _activeClients;

    /// <summary>Creates the adapter over the broker's produce path.</summary>
    public MqttProtocolAdapter(
        IOptions<MqttConfig> config,
        IPayloadProducer producer,
        ILogger<MqttProtocolAdapter> logger)
    {
        _config = config.Value;
        _producer = producer;
        _logger = logger;
    }

    /// <summary>Completes once the adapter accepts connections on its port; never for a disabled adapter.</summary>
    public Task Listening => _listening.Task;

    /// <summary>
    /// Gets the number of currently connected MQTT clients.
    /// </summary>
    public int ActiveClients => _activeClients;

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_config.Enabled)
        {
            _logger.LogDebug("MQTT protocol adapter is disabled");
            return;
        }

        var serverOptionsBuilder = new MqttServerOptionsBuilder()
            .WithDefaultEndpoint()
            .WithDefaultEndpointPort(_config.Port)
            .WithMaxPendingMessagesPerClient(_config.MaxClients)
            .WithKeepAlive();

        // The server has a listener for each address family, and one that is bound to no address is not started: a host
        // without IPv6 took the broker down with it.
        var address = ListenerAddress.EndPoint(_config.BindAddress, _config.Port).Address;
        var both = address.Equals(IPAddress.IPv6Any);
        serverOptionsBuilder
            .WithDefaultEndpointBoundIPAddress(both ? IPAddress.Any : address.AddressFamily == AddressFamily.InterNetwork ? address : IPAddress.None)
            .WithDefaultEndpointBoundIPV6Address(address.AddressFamily == AddressFamily.InterNetworkV6 ? address : IPAddress.None);

        var serverOptions = serverOptionsBuilder.Build();

        var factory = new MqttServerFactory();
        _mqttServer = factory.CreateMqttServer(serverOptions);

        // Validate incoming connections
        _mqttServer.ValidatingConnectionAsync += OnValidatingConnectionAsync;

        // When an MQTT client publishes a message, produce to Surgewave
        _mqttServer.InterceptingPublishAsync += OnInterceptingPublishAsync;

        // Track connected/disconnected clients
        _mqttServer.ClientConnectedAsync += OnClientConnectedAsync;
        _mqttServer.ClientDisconnectedAsync += OnClientDisconnectedAsync;

        // Optionally intercept subscriptions for logging
        _mqttServer.InterceptingSubscriptionAsync += OnInterceptingSubscriptionAsync;

        await _mqttServer.StartAsync();
        _listening.TrySetResult();

        _logger.LogInformation(
            "MQTT protocol adapter listening on port {Port} (max clients: {MaxClients})",
            _config.Port, _config.MaxClients);

        // Wait until cancellation is requested
        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown
        }
        finally
        {
            await _mqttServer.StopAsync();
            _logger.LogInformation("MQTT protocol adapter stopped");
        }
    }

    private Task OnValidatingConnectionAsync(ValidatingConnectionEventArgs e)
    {
        // Enforce maximum client limit
        if (_activeClients >= _config.MaxClients)
        {
            _logger.LogWarning(
                "MQTT max clients reached ({MaxClients}), rejecting connection from {ClientId}",
                _config.MaxClients, e.ClientId);
            e.ReasonCode = MqttConnectReasonCode.QuotaExceeded;
            return Task.CompletedTask;
        }

        // Enforce authentication when anonymous access is disabled
        if (!_config.AllowAnonymous && string.IsNullOrEmpty(e.UserName))
        {
            _logger.LogWarning("MQTT client {ClientId} rejected: authentication required", e.ClientId);
            e.ReasonCode = MqttConnectReasonCode.NotAuthorized;
            return Task.CompletedTask;
        }

        _logger.LogDebug("MQTT client {ClientId} connection accepted", e.ClientId);
        return Task.CompletedTask;
    }

    private async Task OnInterceptingPublishAsync(InterceptingPublishEventArgs e)
    {
        // Skip internal server messages (e.g., from $SYS topics)
        if (string.IsNullOrEmpty(e.ApplicationMessage.Topic))
            return;

        var mqttTopic = e.ApplicationMessage.Topic;
        var surgewaveTopic = MapMqttToSurgewaveTopic(mqttTopic);

        // Extract payload from ReadOnlySequence<byte>
        var payload = e.ApplicationMessage.Payload.ToArray();

        if (payload.Length == 0)
            return;

        try
        {
            // The payload is the value of a record, and the MQTT topic its key (#333): several MQTT topics may map
            // to one Surgewave topic, and on a compacted one the last payload of each MQTT topic is what is kept.
            var result = await _producer.ProduceAsync(
                new PayloadRecord
                {
                    Topic = surgewaveTopic,
                    Key = Encoding.UTF8.GetBytes(mqttTopic),
                    Value = payload,
                    Headers = HeadersOf(e.ApplicationMessage),
                },
                e.CancellationToken).ConfigureAwait(false);

            if (!result.IsAppended)
            {
                // Not stored is not published: the subscribers do not get what the log does not hold, and a
                // publisher that asked for an acknowledgement is told.
                e.ProcessPublish = false;
                e.Response.ReasonCode = result.Status == PayloadProduceStatus.UnknownTopic
                    ? MqttPubAckReasonCode.TopicNameInvalid
                    : MqttPubAckReasonCode.ImplementationSpecificError;
                e.Response.ReasonString = result.Describe(surgewaveTopic);
                _logger.LogWarning(
                    "MQTT PUBLISH from {ClientId} to {MqttTopic} refused: {Reason}",
                    e.ClientId, mqttTopic, result.Describe(surgewaveTopic));
                return;
            }

            _logger.LogDebug(
                "MQTT PUBLISH from {ClientId}: {MqttTopic} -> {SurgewaveTopic} ({Bytes} bytes)",
                e.ClientId, mqttTopic, surgewaveTopic, payload.Length);
        }
        catch (Exception ex)
        {
            e.ProcessPublish = false;
            e.Response.ReasonCode = MqttPubAckReasonCode.ImplementationSpecificError;
            _logger.LogError(ex,
                "Failed to produce MQTT message to Surgewave topic {SurgewaveTopic} from {ClientId}",
                surgewaveTopic, e.ClientId);
        }
    }

    // The user properties of an MQTT 5 message under their own names, and what else it says about its payload (#335).
    private static ReadOnlyMemory<byte> HeadersOf(MqttApplicationMessage message)
    {
        var headers = new List<KeyValuePair<string, ReadOnlyMemory<byte>>>();
        foreach (var property in message.UserProperties ?? [])
            headers.Add(new(property.Name, property.ValueBuffer));
        if (!string.IsNullOrEmpty(message.ContentType))
            headers.Add(new("mqtt.content-type", Encoding.UTF8.GetBytes(message.ContentType)));
        if (!string.IsNullOrEmpty(message.ResponseTopic))
            headers.Add(new("mqtt.response-topic", Encoding.UTF8.GetBytes(message.ResponseTopic)));
        if (message.CorrelationData is { Length: > 0 } correlation)
            headers.Add(new("mqtt.correlation-data", correlation));
        return RecordHeaders.Encode(headers);
    }

    private Task OnClientConnectedAsync(ClientConnectedEventArgs e)
    {
        Interlocked.Increment(ref _activeClients);
        _logger.LogInformation("MQTT client connected: {ClientId} (active: {ActiveClients})",
            e.ClientId, _activeClients);
        return Task.CompletedTask;
    }

    private Task OnClientDisconnectedAsync(ClientDisconnectedEventArgs e)
    {
        Interlocked.Decrement(ref _activeClients);
        _logger.LogInformation("MQTT client disconnected: {ClientId} (active: {ActiveClients})",
            e.ClientId, _activeClients);
        return Task.CompletedTask;
    }

    private Task OnInterceptingSubscriptionAsync(InterceptingSubscriptionEventArgs e)
    {
        _logger.LogDebug("MQTT client {ClientId} subscribing to {TopicFilter}",
            e.ClientId, e.TopicFilter.Topic);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Maps an MQTT topic to a Surgewave topic name.
    /// Replaces MQTT '/' separators with '.' and prepends the configured prefix.
    /// For example, "sensors/temp" becomes "mqtt.sensors.temp" with prefix "mqtt.".
    /// </summary>
    internal static string MapMqttToSurgewaveTopic(string mqttTopic, string topicPrefix)
    {
        var normalized = mqttTopic.Replace('/', '.');
        return string.Concat(topicPrefix, normalized);
    }

    private string MapMqttToSurgewaveTopic(string mqttTopic)
        => MapMqttToSurgewaveTopic(mqttTopic, _config.TopicPrefix);

    /// <inheritdoc />
    public override void Dispose()
    {
        _mqttServer?.Dispose();
        base.Dispose();
    }
}
