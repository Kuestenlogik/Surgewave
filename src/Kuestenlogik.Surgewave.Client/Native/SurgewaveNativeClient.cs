using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Client.Native.Operations.Admin;
using Kuestenlogik.Surgewave.Client.Native.Operations.Cluster;
using Kuestenlogik.Surgewave.Client.Native.Operations.Connect;
using Kuestenlogik.Surgewave.Client.Native.Operations.ConsumerGroups;
using Kuestenlogik.Surgewave.Client.Native.Operations.Plugins;
using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;
using Kuestenlogik.Surgewave.Client.Native.Operations.Topics;
using Kuestenlogik.Surgewave.Client.Native.Operations.Transactions;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Streaming;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>
/// Surgewave native protocol client for high-performance message operations.
/// Provides optimized binary protocol communication with Surgewave brokers.
/// Uses pipelined request/response for maximum throughput.
///
/// Usage:
/// <code>
/// await using var client = new SurgewaveNativeClient("localhost", 9092);
/// await client.ConnectAsync();
///
/// // Topic operations
/// await client.Topics.CreateAsync("my-topic", partitions: 3);
/// var topics = await client.Topics.ListAsync();
///
/// // Messaging operations
/// await client.Messaging.SendBatchAsync("my-topic", 0, messages);
/// var result = await client.Messaging.ReceiveAsync("my-topic", 0, offset: 0);
///
/// // Consumer group operations
/// await client.Groups.JoinAsync(groupId, memberId, ...);
///
/// // Transaction operations
/// var producerId = await client.Transactions.InitProducerIdAsync(transactionalId);
///
/// // Admin operations (quotas, ACLs, elections, broker config)
/// await client.Admin.DescribeAclsAsync();
///
/// // Schema Registry operations
/// await client.Schema.RegisterSchemaAsync(subject, schema, "AVRO");
///
/// // Connect operations
/// await client.Connect.CreateConnectorAsync(name, config);
/// </code>
/// </summary>
public sealed class SurgewaveNativeClient : IAsyncDisposable
{
    private readonly SurgewaveConnectionManager _connectionManager;
    private readonly ClusterRoutes _routes;

    // Lazy-initialized operation handlers (composition pattern)
    private SurgewaveTopicOperations? _topics;
    private SurgewaveMessagingOperations? _messaging;
    private SurgewaveClusterOperations? _cluster;
    private SurgewaveConsumerGroupOperations? _groups;
    private SurgewaveTransactionOperations? _transactions;
    private SurgewaveCrossTopicTransactionOperations? _crossTopicTransactions;
    private SurgewaveAdminOperations? _admin;
    private SurgewaveSchemaRegistryOperations? _schema;
    private SurgewaveConnectOperations? _connect;
    private SurgewavePluginOperations? _plugins;

    /// <summary>Topic management operations.</summary>
    public SurgewaveTopicOperations Topics => _topics ??= new(this);

    /// <summary>Produce and fetch operations.</summary>
    public SurgewaveMessagingOperations Messaging => _messaging ??= new(this);

    /// <summary>Cluster management operations.</summary>
    public SurgewaveClusterOperations Cluster => _cluster ??= new(this);

    /// <summary>Consumer group operations.</summary>
    public SurgewaveConsumerGroupOperations Groups => _groups ??= new(this);

    /// <summary>Transaction operations.</summary>
    public SurgewaveTransactionOperations Transactions => _transactions ??= new(this);

    /// <summary>Cross-topic transaction operations (atomic writes across multiple topics).</summary>
    public SurgewaveCrossTopicTransactionOperations CrossTopicTransactions => _crossTopicTransactions ??= new(this);

    /// <summary>Admin operations (quotas, ACLs, elections, broker config).</summary>
    public SurgewaveAdminOperations Admin => _admin ??= new(this);

    /// <summary>Schema Registry operations.</summary>
    public SurgewaveSchemaRegistryOperations Schema => _schema ??= new(this);

    /// <summary>Kafka Connect operations.</summary>
    public SurgewaveConnectOperations Connect => _connect ??= new(this);

    /// <summary>Plugin/Marketplace operations.</summary>
    public SurgewavePluginOperations Plugins => _plugins ??= new(this);

    /// <summary>
    /// Creates a client with the specified host and port.
    /// </summary>
#pragma warning disable CA2000 // Connection manager is disposed in DisposeAsync
    public SurgewaveNativeClient(string host, int port, bool enablePipelining = true)
        : this(new SurgewaveConnectionManager(host, port, enablePipelining))
    {
    }
#pragma warning restore CA2000

    /// <summary>
    /// Creates a client with the specified transport type.
    /// </summary>
#pragma warning disable CA2000 // Connection manager is disposed in DisposeAsync
    public SurgewaveNativeClient(
        string host,
        int port,
        SurgewaveTransportType transportType,
        bool enablePipelining = true,
        ILogger? logger = null)
        : this(new SurgewaveConnectionManager(host, port, transportType, enablePipelining, logger))
    {
    }
#pragma warning restore CA2000

    /// <summary>
    /// Creates a client for a list of brokers, <c>host:port</c> separated by commas. It connects to the first of them
    /// that can be connected to.
    /// </summary>
#pragma warning disable CA2000 // Connection manager is disposed in DisposeAsync
    public SurgewaveNativeClient(
        string bootstrapServers,
        SurgewaveTransportType transportType = SurgewaveTransportType.Tcp,
        bool enablePipelining = true,
        ILogger? logger = null)
        : this(new SurgewaveConnectionManager(BrokerAddress.ParseAll(bootstrapServers), transportType, enablePipelining, logger))
    {
    }
#pragma warning restore CA2000

    /// <summary>
    /// Creates a client with a custom transport.
    /// </summary>
#pragma warning disable CA2000 // Connection manager is disposed in DisposeAsync
    public SurgewaveNativeClient(ISurgewaveTransport transport)
        : this(new SurgewaveConnectionManager(transport))
    {
    }
#pragma warning restore CA2000

    /// <summary>
    /// Creates a client with a connection manager.
    /// </summary>
    internal SurgewaveNativeClient(SurgewaveConnectionManager connectionManager)
    {
        _connectionManager = connectionManager;
        _routes = new ClusterRoutes(connectionManager);
    }

    /// <inheritdoc cref="SurgewaveConnectionManager.ConnectTimeout"/>
    public TimeSpan ConnectTimeout
    {
        get => _connectionManager.ConnectTimeout;
        set => _connectionManager.ConnectTimeout = value;
    }

    /// <summary>
    /// What a send is answered after: 1, the default, once the partition's leader has the records; -1 once every
    /// in-sync replica has them, so that they outlive the leader (#282). 0 is taken as 1: the native protocol answers
    /// every send.
    /// </summary>
    public short RequiredAcks { get; set; } = NativeAcks.Leader;

    /// <inheritdoc cref="SurgewaveConnectionManager.ResponseTimeout"/>
    public TimeSpan ResponseTimeout
    {
        get => _connectionManager.ResponseTimeout;
        set => _connectionManager.ResponseTimeout = value;
    }

    /// <inheritdoc cref="SurgewaveConnectionManager.Sasl"/>
    public SaslOptions? Sasl
    {
        get => _connectionManager.Sasl;
        set => _connectionManager.Sasl = value;
    }

    /// <inheritdoc cref="SurgewaveConnectionManager.AutoReconnect"/>
    public bool AutoReconnect
    {
        get => _connectionManager.AutoReconnect;
        set => _connectionManager.AutoReconnect = value;
    }

    /// <summary>
    /// Connect to the Surgewave broker using native protocol. A client that has lost its connection connects again.
    /// </summary>
    /// <exception cref="BrokerUnreachableException">No broker could be connected to within <see cref="ConnectTimeout"/>.</exception>
    public Task ConnectAsync(CancellationToken cancellationToken = default)
        => _connectionManager.ConnectAsync(cancellationToken);

    /// <summary>
    /// Connects if the broker speaks the native protocol, and gives up after <paramref name="patience"/> if something
    /// answers that does not.
    /// </summary>
    internal async Task DetectAsync(TimeSpan patience, CancellationToken cancellationToken)
    {
        _connectionManager.DetectionTimeout = patience;
        await _connectionManager.ConnectAsync(cancellationToken).ConfigureAwait(false);
        _connectionManager.DetectionTimeout = null;
    }

    /// <inheritdoc cref="SurgewaveConnectionManager.ReconnectAsync"/>
    internal Task ReconnectAsync(CancellationToken cancellationToken)
        => _connectionManager.ReconnectAsync(cancellationToken);

    /// <summary>
    /// Whether the client is currently connected.
    /// </summary>
    public bool IsConnected => _connectionManager.IsConnected;

    /// <summary>
    /// Enable or disable compression for large payloads (default: enabled).
    /// </summary>
    public bool CompressionEnabled
    {
        get => _connectionManager.CompressionEnabled;
        set => _connectionManager.CompressionEnabled = value;
    }

    /// <summary>
    /// Send a request and receive a response.
    /// Used by operation handlers to communicate with the broker.
    /// </summary>
    internal Task<(SurgewaveResponseHeader header, ReadOnlyMemory<byte> payload)> SendRequestAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
        => _connectionManager.SendRequestAsync(opCode, payload, cancellationToken);

    /// <summary>
    /// Send a request and receive a response whose payload may be borrowed from the transport's
    /// pool (#80). Used by the read-heavy operations — a fetch would otherwise allocate an array
    /// the size of the fetched data on every call. Dispose the lease after decoding.
    /// </summary>
    internal Task<Transport.SurgewaveResponseLease> SendRequestLeasedAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        CancellationToken cancellationToken)
        => _connectionManager.SendRequestLeasedAsync(opCode, payload, cancellationToken);

    /// <summary>
    /// Sends a request to the leader of a partition: to the broker this client is connected to, or, where another one
    /// leads it, there (#282). The response is borrowed, as with <see cref="SendRequestLeasedAsync"/>.
    /// </summary>
    internal Task<Transport.SurgewaveResponseLease> SendToLeaderAsync(
        string topic, int partition, SurgewaveOpCode opCode, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
        => _routes.SendAsync(new(topic, partition), opCode, payload, cancellationToken);

    /// <summary>As <see cref="SendToLeaderAsync"/>, to the coordinator of a consumer group.</summary>
    internal Task<Transport.SurgewaveResponseLease> SendToCoordinatorAsync(
        string groupId, SurgewaveOpCode opCode, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
        => _routes.SendAsync(ClusterRoutes.Destination.Group(groupId), opCode, payload, cancellationToken);

    /// <inheritdoc cref="Streaming.StreamSubscriptions.Add"/>
    internal void AddSubscription(string subscriptionId, Action<StreamRecordPayload, int> onBatch)
        => _connectionManager.AddSubscription(subscriptionId, onBatch);

    /// <inheritdoc cref="Streaming.StreamSubscriptions.Remove"/>
    internal void RemoveSubscription(string subscriptionId)
        => _connectionManager.RemoveSubscription(subscriptionId);

    /// <summary>
    /// Completes when the connection has ended, with why. For what waits on the connection without a request of
    /// its own in flight, as SurgewaveStreamingConsumer does (#281).
    /// </summary>
    internal Task<Exception> ConnectionEnded => _connectionManager.ConnectionEnded;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        await _routes.DisposeAsync().ConfigureAwait(false);
        await _connectionManager.DisposeAsync().ConfigureAwait(false);
    }
}
