namespace Kuestenlogik.Surgewave.Control.Services;

using Kuestenlogik.Surgewave.Control.Models;

/// <summary>Works with a cluster: topics, groups, connectors, records and settings.</summary>
public interface ISurgewaveApiClient
{
    // Cluster
    /// <summary>The cluster; null when it does not answer.</summary>
    Task<ClusterInfo?> GetClusterInfoAsync(string? clusterId = null, CancellationToken ct = default);

    /// <summary>The brokers.</summary>
    Task<IReadOnlyList<BrokerInfo>> ListBrokersAsync(string? clusterId = null, CancellationToken ct = default);

    // Topics
    /// <summary>The topics.</summary>
    Task<IReadOnlyList<TopicInfo>> ListTopicsAsync(string? clusterId = null, bool includeInternal = false, CancellationToken ct = default);

    /// <summary>A topic with its partitions; null when it does not exist.</summary>
    Task<TopicDescription?> DescribeTopicAsync(string topic, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Creates a topic; false when the broker refused.</summary>
    Task<bool> CreateTopicAsync(CreateTopicRequest request, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Deletes a topic; false when the broker refused.</summary>
    Task<bool> DeleteTopicAsync(string topic, string? clusterId = null, CancellationToken ct = default);

    // Consumer Groups
    /// <summary>The consumer groups.</summary>
    Task<IReadOnlyList<ConsumerGroupInfo>> ListConsumerGroupsAsync(string? clusterId = null, CancellationToken ct = default);

    /// <summary>A consumer group with its members; null when it does not exist.</summary>
    Task<ConsumerGroupDescription?> DescribeConsumerGroupAsync(string groupId, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Deletes a consumer group; false when the broker refused.</summary>
    Task<bool> DeleteConsumerGroupAsync(string groupId, string? clusterId = null, CancellationToken ct = default);

    // Health
    /// <summary>Whether the cluster answers.</summary>
    Task<bool> PingAsync(string? clusterId = null, CancellationToken ct = default);

    /// <summary>How the broker is doing; null when it does not answer.</summary>
    Task<HealthDetails?> GetHealthDetailsAsync(CancellationToken ct = default);

    // Connectors
    /// <summary>Names of the connectors.</summary>
    Task<IReadOnlyList<string>> ListConnectorsAsync(string? clusterId = null, CancellationToken ct = default);

    /// <summary>A connector; null when it does not exist.</summary>
    Task<ConnectorInfo?> GetConnectorAsync(string name, string? clusterId = null, CancellationToken ct = default);

    /// <summary>How a connector is doing; null when it does not exist.</summary>
    Task<ConnectorStatus?> GetConnectorStatusAsync(string name, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Creates a connector; false when the broker refused.</summary>
    Task<bool> CreateConnectorAsync(string name, Dictionary<string, string> config, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Deletes a connector; false when the broker refused.</summary>
    Task<bool> DeleteConnectorAsync(string name, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Pauses a connector; false when the broker refused.</summary>
    Task<bool> PauseConnectorAsync(string name, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Lets a paused connector go on; false when the broker refused.</summary>
    Task<bool> ResumeConnectorAsync(string name, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Restarts a connector, with its tasks if asked to; false when the broker refused.</summary>
    Task<bool> RestartConnectorAsync(string name, bool includeTasks = false, bool onlyFailed = false, string? clusterId = null, CancellationToken ct = default);

    /// <summary>The kinds of connectors the broker offers.</summary>
    Task<IReadOnlyList<ConnectorPluginInfo>> ListConnectorPluginsAsync(string? clusterId = null, CancellationToken ct = default);

    // Message Browser
    /// <summary>Records of a partition from an offset on; null when they could not be read.</summary>
    Task<MessagesResult?> GetMessagesAsync(string topic, int partition, long offset = 0, int limit = 20, CancellationToken ct = default);

    /// <summary>One record; null when there is none at the offset.</summary>
    Task<MessageDetail?> GetMessageAsync(string topic, int partition, long offset, CancellationToken ct = default);

    // Message Producer
    /// <summary>Writes a record; null when the broker refused.</summary>
    Task<ProduceMessageResult?> ProduceMessageAsync(string topic, ProduceMessageRequest request, CancellationToken ct = default);

    /// <summary>Writes several records.</summary>
    Task<IReadOnlyList<ProduceMessageResult>> ProduceBatchAsync(string topic, IReadOnlyList<ProduceMessageRequest> requests, CancellationToken ct = default);

    // Seek by Timestamp
    /// <summary>Offset of the first record written at a time or later; null when it could not be found.</summary>
    Task<long?> GetOffsetForTimestampAsync(string topic, int partition, DateTimeOffset timestamp, CancellationToken ct = default);

    // Consumer Lag
    /// <summary>How far each consumer group is behind.</summary>
    Task<IReadOnlyList<ConsumerGroupLag>> GetAllConsumerLagsAsync(string? clusterId = null, CancellationToken ct = default);

    /// <summary>How far a consumer group is behind; null when it does not exist.</summary>
    Task<ConsumerGroupLag?> GetConsumerGroupLagAsync(string groupId, string? clusterId = null, CancellationToken ct = default);

    // Offset Reset
    /// <summary>Moves the offsets of a consumer group; false when the broker refused.</summary>
    Task<bool> ResetConsumerGroupOffsetsAsync(string groupId, string topic, string resetStrategy, DateTimeOffset? timestamp = null, long? offset = null, string? clusterId = null, CancellationToken ct = default);

    // Broker Config
    /// <summary>The settings of a broker.</summary>
    Task<IReadOnlyList<BrokerConfigEntry>> GetBrokerConfigsAsync(int brokerId, string? clusterId = null, CancellationToken ct = default);

    /// <summary>Changes a setting of a broker; false when the broker refused.</summary>
    Task<bool> AlterBrokerConfigAsync(int brokerId, string key, string value, string? clusterId = null, CancellationToken ct = default);

    // SQL Query
    /// <summary>Runs a SQL query; null when the broker refused.</summary>
    Task<SqlQueryResult?> ExecuteSqlAsync(string sql, CancellationToken ct = default);

    /// <summary>Creates a SQL query that keeps running; null when the broker refused.</summary>
    Task<SqlContinuousQueryInfo?> CreateContinuousQueryAsync(string sql, string name, CancellationToken ct = default);

    /// <summary>The SQL queries that keep running.</summary>
    Task<IReadOnlyList<SqlContinuousQueryInfo>> ListContinuousQueriesAsync(CancellationToken ct = default);

    /// <summary>Ends a SQL query that keeps running; false when the broker refused.</summary>
    Task<bool> TerminateContinuousQueryAsync(string queryId, CancellationToken ct = default);
}
