namespace Kuestenlogik.Surgewave.Gateway.WebSocket.Protocol;

/// <summary>
/// Types of WebSocket messages.
/// </summary>
public static class WebSocketMessageType
{
    // Client -> Server
    /// <summary>A client subscribes to a topic.</summary>
    public const string Subscribe = "subscribe";

    /// <summary>A client ends a subscription.</summary>
    public const string Unsubscribe = "unsubscribe";

    /// <summary>A client writes one record.</summary>
    public const string Produce = "produce";

    /// <summary>A client writes several records.</summary>
    public const string ProduceBatch = "produce_batch";

    /// <summary>A client commits the offsets of a consumer group.</summary>
    public const string Commit = "commit";

    /// <summary>A client asks for something about the cluster.</summary>
    public const string Admin = "admin";

    /// <summary>A client checks that the connection is alive.</summary>
    public const string Ping = "ping";

    // Server -> Client
    /// <summary>Answers <see cref="Subscribe"/>.</summary>
    public const string SubscribeResponse = "subscribe_response";

    /// <summary>Answers <see cref="Unsubscribe"/>.</summary>
    public const string UnsubscribeResponse = "unsubscribe_response";

    /// <summary>One record of a subscription.</summary>
    public const string Message = "message";

    /// <summary>Several records of a subscription.</summary>
    public const string MessageBatch = "message_batch";

    /// <summary>Answers <see cref="Produce"/>.</summary>
    public const string ProduceResponse = "produce_response";

    /// <summary>Answers <see cref="ProduceBatch"/>.</summary>
    public const string ProduceBatchResponse = "produce_batch_response";

    /// <summary>Answers <see cref="Commit"/>.</summary>
    public const string CommitResponse = "commit_response";

    /// <summary>Answers <see cref="Admin"/>.</summary>
    public const string AdminResponse = "admin_response";

    /// <summary>Something changed in the cluster.</summary>
    public const string AdminEvent = "admin_event";

    /// <summary>A message could not be handled.</summary>
    public const string Error = "error";

    /// <summary>Answers <see cref="Ping"/>.</summary>
    public const string Pong = "pong";
}

/// <summary>
/// Admin action types.
/// </summary>
public static class AdminActionType
{
    /// <summary>Lists the topics.</summary>
    public const string ListTopics = "list_topics";

    /// <summary>Describes a topic.</summary>
    public const string DescribeTopic = "describe_topic";

    /// <summary>Lists the consumer groups.</summary>
    public const string ListConsumerGroups = "list_consumer_groups";

    /// <summary>Describes a consumer group.</summary>
    public const string DescribeConsumerGroup = "describe_consumer_group";

    /// <summary>Describes the cluster.</summary>
    public const string GetClusterInfo = "get_cluster_info";
}

/// <summary>
/// Admin event types for broadcasting.
/// </summary>
public static class AdminEventType
{
    /// <summary>A topic was created.</summary>
    public const string TopicCreated = "topic_created";

    /// <summary>A topic was deleted.</summary>
    public const string TopicDeleted = "topic_deleted";

    /// <summary>A topic got more partitions.</summary>
    public const string PartitionAdded = "partition_added";

    /// <summary>The partitions of a consumer group were spread anew.</summary>
    public const string ConsumerGroupRebalanced = "consumer_group_rebalanced";

    /// <summary>The gateway has reached a broker.</summary>
    public const string ConnectionEstablished = "connection_established";

    /// <summary>The gateway has lost a broker.</summary>
    public const string ConnectionClosed = "connection_closed";
}

/// <summary>
/// Error codes for WebSocket error responses.
/// </summary>
public static class WebSocketErrorCode
{
    /// <summary>The message is not valid JSON or lacks something.</summary>
    public const string InvalidMessage = "INVALID_MESSAGE";

    /// <summary>The gateway knows no cluster of this name.</summary>
    public const string UnknownCluster = "UNKNOWN_CLUSTER";

    /// <summary>The cluster has no topic of this name.</summary>
    public const string UnknownTopic = "UNKNOWN_TOPIC";

    /// <summary>The subscription could not be made.</summary>
    public const string SubscribeError = "SUBSCRIBE_ERROR";

    /// <summary>The connection has no subscription with this id.</summary>
    public const string SubscriptionNotFound = "SUBSCRIPTION_NOT_FOUND";

    /// <summary>The connection already has as many subscriptions as it may.</summary>
    public const string MaxSubscriptionsExceeded = "MAX_SUBSCRIPTIONS_EXCEEDED";

    /// <summary>The records could not be written.</summary>
    public const string ProduceFailed = "PRODUCE_FAILED";

    /// <summary>The offsets could not be committed.</summary>
    public const string CommitFailed = "COMMIT_FAILED";

    /// <summary>The client may not do this.</summary>
    public const string Unauthorized = "UNAUTHORIZED";

    /// <summary>The gateway failed.</summary>
    public const string InternalError = "INTERNAL_ERROR";
}
