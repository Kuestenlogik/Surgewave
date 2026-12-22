using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Source-generated high-performance logging for SurgewaveBroker
/// </summary>
internal static partial class Log
{
    // Broker lifecycle
    [LoggerMessage(Level = LogLevel.Information, Message = "Starting Surgewave broker on {Host}:{Port}")]
    public static partial void BrokerStarting(ILogger logger, string host, int port);

    [LoggerMessage(Level = LogLevel.Information, Message = "Data directory: {DataDirectory}")]
    public static partial void DataDirectory(ILogger logger, string dataDirectory);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker started successfully")]
    public static partial void BrokerStarted(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Client listener {Name} on {EndPoint} tells its clients {Host}:{Port}")]
    public static partial void FurtherListenerStarted(ILogger logger, string name, System.Net.EndPoint? endPoint, string host, int port);

    // Client connections
    [LoggerMessage(Level = LogLevel.Information, Message = "Client connected from {Endpoint}")]
    public static partial void ClientConnected(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "Client disconnected: {Endpoint}")]
    public static partial void ClientDisconnected(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error accepting client")]
    public static partial void ErrorAcceptingClient(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Client error for {Endpoint}")]
    public static partial void ClientError(ILogger logger, Exception ex, object? endpoint);

    // Request handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Waiting for request")]
    public static partial void WaitingForRequest(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Received {ApiKey} request (size: {Size}, correlationId: {CorrelationId})")]
    public static partial void RequestReceived(ILogger logger, object? endpoint, object apiKey, int size, int correlationId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Sending response for correlationId: {CorrelationId}")]
    public static partial void SendingResponse(ILogger logger, object? endpoint, int correlationId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Response sent successfully")]
    public static partial void ResponseSent(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}] Received non-Kafka request type: {RequestType}")]
    public static partial void NonKafkaRequest(ILogger logger, object? endpoint, string requestType);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] End of stream")]
    public static partial void EndOfStream(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] Rejected non-native connection: Kafka wire protocol is disabled (Surgewave:Kafka:Enabled=false)")]
    public static partial void KafkaDisabled(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] IO error")]
    public static partial void IoError(ILogger logger, Exception ex, object? endpoint);

    // Produce handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "Stored RecordBatch for {Topic}-{Partition}, baseOffset={BaseOffset}, size={Size} bytes")]
    public static partial void RecordBatchStored(ILogger logger, string topic, int partition, long baseOffset, int size);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error producing to {Topic}-{Partition}")]
    public static partial void ProduceError(ILogger logger, Exception ex, string topic, int partition);

    // Fetch handling
    [LoggerMessage(Level = LogLevel.Trace, Message = "Read {BatchCount} batches from {Topic}-{Partition} at offset {FetchOffset}")]
    public static partial void BatchesRead(ILogger logger, int batchCount, string topic, int partition, long fetchOffset);

    [LoggerMessage(Level = LogLevel.Trace, Message = "Combined {BatchCount} batches into {RecordSetSize} bytes")]
    public static partial void BatchesCombined(ILogger logger, int batchCount, int recordSetSize);

    [LoggerMessage(Level = LogLevel.Trace, Message = "LogStartOffset={LogStartOffset}, HighWatermark={HighWatermark}")]
    public static partial void LogOffsets(ILogger logger, long logStartOffset, long highWatermark);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error fetching from {Topic}-{Partition}")]
    public static partial void FetchError(ILogger logger, Exception ex, string topic, int partition);

    [LoggerMessage(Level = LogLevel.Trace, Message = "[FetchDebug] {Topic}-{Partition} fetchOffset={FetchOffset}, logStartOffset={LogStartOffset}, nextOffset={NextOffset}, logExists={LogExists}")]
    public static partial void FetchDebug(ILogger logger, string topic, int partition, long fetchOffset, long logStartOffset, long nextOffset, bool logExists);

    // Metadata handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "Metadata request for ALL topics, found {TopicCount} topics")]
    public static partial void MetadataAllTopics(ILogger logger, int topicCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Metadata request for empty topic list (treating as ALL), found {TopicCount} topics")]
    public static partial void MetadataEmptyList(ILogger logger, int topicCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Metadata request for specific topics: {Topics}")]
    public static partial void MetadataSpecificTopics(ILogger logger, string topics);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Processing metadata for topic: {Topic}")]
    public static partial void ProcessingMetadata(ILogger logger, string topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Auto-creating topic: {Topic}")]
    public static partial void AutoCreatingTopic(ILogger logger, string topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Topic created: {Topic}, partitions: {PartitionCount}")]
    public static partial void TopicCreated(ILogger logger, string topic, int partitionCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "Topic deleted: {Topic}")]
    public static partial void TopicDeleted(ILogger logger, string topic);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error creating topic: {Topic}")]
    public static partial void CreateTopicError(ILogger logger, Exception ex, string topic);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error deleting topic: {Topic}")]
    public static partial void DeleteTopicError(ILogger logger, Exception ex, string topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Metadata response: Broker[0] NodeId={NodeId}, Host={Host}, Port={Port}")]
    public static partial void MetadataResponse(ILogger logger, int nodeId, string host, int port);

    [LoggerMessage(Level = LogLevel.Debug, Message = "  Topic: {TopicName}, ErrorCode={ErrorCode}, Partitions={PartitionCount}")]
    public static partial void MetadataTopicInfo(ILogger logger, string topicName, object errorCode, int partitionCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "    Partition {PartitionId}: Leader={Leader}, Replicas=[{Replicas}], ISR=[{Isr}], ErrorCode={ErrorCode}")]
    public static partial void MetadataPartitionInfo(ILogger logger, int partitionId, int leader, string replicas, string isr, object errorCode);

    // ConsumerGroupCoordinator - SyncGroup handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] GroupId={GroupId}, MemberId={MemberId}, GenerationId={GenerationId}")]
    public static partial void SyncGroupRequest(ILogger logger, string groupId, string memberId, int generationId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] Assignments.Length={AssignmentsLength}")]
    public static partial void SyncGroupAssignmentsCount(ILogger logger, int assignmentsLength);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] Group not found: {GroupId}")]
    public static partial void SyncGroupNotFound(ILogger logger, string groupId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] Leader sending assignments for {MemberCount} members")]
    public static partial void SyncGroupLeaderAssignments(ILogger logger, int memberCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] Assignment for {MemberId}: {AssignmentLength} bytes")]
    public static partial void SyncGroupMemberAssignment(ILogger logger, string memberId, int assignmentLength);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[SyncGroup] Returning assignment for {MemberId}: {AssignmentLength} bytes")]
    public static partial void SyncGroupReturningAssignment(ILogger logger, string memberId, int assignmentLength);

    // Shutdown handling
    [LoggerMessage(Level = LogLevel.Information, Message = "Broker shutdown starting...")]
    public static partial void ShutdownStarting(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Stopped accepting new connections")]
    public static partial void ShutdownStoppedListener(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Waiting for {ClientCount} connection(s) to answer what they have read and end")]
    public static partial void ShutdownWaitingForClients(ILogger logger, int clientCount);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Shutdown timeout: {RemainingCount} client(s) still active, forcing disconnect")]
    public static partial void ShutdownClientTimeout(ILogger logger, int remainingCount);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error during client task completion")]
    public static partial void ShutdownClientError(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Disposing resources")]
    public static partial void ShutdownDisposingResources(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Broker shutdown complete")]
    public static partial void ShutdownComplete(ILogger logger);

    // CoordinatorStateLog: __consumer_offsets (#205), __transaction_state (#197)
    [LoggerMessage(Level = LogLevel.Information, Message = "Loading {Topic}-{Partition}")]
    public static partial void StatePartitionLoading(ILogger logger, string topic, int partition);

    [LoggerMessage(Level = LogLevel.Information, Message = "Loaded {Topic}-{Partition}: {Records} record(s)")]
    public static partial void StatePartitionLoaded(ILogger logger, string topic, int partition, int records);

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "{Topic}-{Partition} is read up to offset {End} and is served once the in-sync replicas hold it: the high watermark has not reached it yet")]
    public static partial void StatePartitionWaitsForHighWatermark(ILogger logger, string topic, int partition, long end);

    [LoggerMessage(Level = LogLevel.Error, Message = "Reading {Topic}-{Partition} failed; it is served from what was read")]
    public static partial void StatePartitionLoadFailed(ILogger logger, string topic, int partition, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Reading {Topic}-{Partition} made no progress at offset {Position} of {End}; it is served from what was read")]
    public static partial void StatePartitionLoadStalled(ILogger logger, string topic, int partition, long position, long end);

    [LoggerMessage(Level = LogLevel.Information, Message = "No longer serving {Topic}-{Partition}")]
    public static partial void StatePartitionUnloaded(ILogger logger, string topic, int partition);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Writing to {Topic}-{Partition} failed")]
    public static partial void StateAppendFailed(ILogger logger, string topic, int partition, Exception ex);

    // OffsetFetch debugging
    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] GroupId={GroupId}, Topics={TopicCount}")]
    public static partial void OffsetFetchRequest(ILogger logger, string groupId, int topicCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] Group {GroupId} not in memory, checking store")]
    public static partial void OffsetFetchGroupNotInMemory(ILogger logger, string groupId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] Group {GroupId} in memory, CommittedOffsets count={Count}")]
    public static partial void OffsetFetchGroupInMemory(ILogger logger, string groupId, int count);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] From store: {GroupId}/{Topic}/{Partition} -> {Offset}")]
    public static partial void OffsetFetchFromStore(ILogger logger, string groupId, string topic, int partition, long offset);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] From memory: key={Key} -> {Offset}")]
    public static partial void OffsetFetchFromMemory(ILogger logger, string key, long offset);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[OffsetFetch] Fallback to store: {GroupId}/{Topic}/{Partition} -> {Offset}")]
    public static partial void OffsetFetchFallbackToStore(ILogger logger, string groupId, string topic, int partition, long offset);

    // JoinGroup debugging
    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] GroupId={GroupId}, MemberId={MemberId}, Protocols={ProtocolCount}, MetadataSize={MetadataSize}")]
    public static partial void JoinGroupRequest(ILogger logger, string groupId, string memberId, int protocolCount, int metadataSize);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] Created new group: {GroupId}")]
    public static partial void JoinGroupCreated(ILogger logger, string groupId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] Added member {MemberId}, metadata size={MetadataSize}")]
    public static partial void JoinGroupMemberAdded(ILogger logger, string memberId, int metadataSize);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] Updated member {MemberId}, metadata size={MetadataSize}")]
    public static partial void JoinGroupMemberUpdated(ILogger logger, string memberId, int metadataSize);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] Member={MemberId}, Leader={LeaderId}, IsLeader={IsLeader}, TotalMembers={TotalMembers}")]
    public static partial void JoinGroupLeaderInfo(ILogger logger, string memberId, string leaderId, bool isLeader, int totalMembers);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[JoinGroup] Response for {MemberId}: returning {MemberCount} members, total metadata bytes={TotalMetadataBytes}")]
    public static partial void JoinGroupResponse(ILogger logger, string memberId, int memberCount, int totalMetadataBytes);

    [LoggerMessage(Level = LogLevel.Information, Message = "Group {GroupId} rebalances: {Reason}; {Members} member(s) must rejoin")]
    public static partial void GroupRebalanceStarted(ILogger logger, string groupId, string reason, int members);

    [LoggerMessage(Level = LogLevel.Information, Message = "Group {GroupId} is at generation {Generation} with {Members} member(s), led by {LeaderId}")]
    public static partial void GroupRebalanceCompleted(ILogger logger, string groupId, int generation, int members, string leaderId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Group {GroupId}: generation {Generation} did not reach __consumer_offsets; a coordinator taking the group over counts from the last one that did")]
    public static partial void GroupGenerationNotRecorded(ILogger logger, string groupId, int generation, Exception? ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Group {GroupId} dropped member {MemberId}: {Reason}")]
    public static partial void GroupMemberDropped(ILogger logger, string groupId, string memberId, string reason);

    // TLS handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] TLS handshake starting")]
    public static partial void TlsHandshakeStarting(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[{Endpoint}] TLS handshake completed")]
    public static partial void TlsHandshakeCompleted(ILogger logger, object? endpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "[{Endpoint}] TLS handshake failed")]
    public static partial void TlsHandshakeFailed(ILogger logger, Exception ex, object? endpoint);

    [LoggerMessage(Level = LogLevel.Information, Message = "TLS enabled: {TlsSummary}")]
    public static partial void TlsConfigured(ILogger logger, string tlsSummary);

    // DeleteGroups handling
    [LoggerMessage(Level = LogLevel.Debug, Message = "[DeleteGroups] Request for {GroupCount} groups")]
    public static partial void DeleteGroupsRequest(ILogger logger, int groupCount);

    [LoggerMessage(Level = LogLevel.Information, Message = "[DeleteGroups] Deleted group {GroupId}")]
    public static partial void DeleteGroupsDeleted(ILogger logger, string groupId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[DeleteGroups] Group {GroupId} not empty (has {MemberCount} members)")]
    public static partial void DeleteGroupsNotEmpty(ILogger logger, string groupId, int memberCount);

    [LoggerMessage(Level = LogLevel.Debug, Message = "[DeleteGroups] Group {GroupId} not found")]
    public static partial void DeleteGroupsNotFound(ILogger logger, string groupId);
}
