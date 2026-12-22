using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Client.Native.Operations.Transactions;

/// <summary>
/// Fluent builder for transaction operations.
/// </summary>
public sealed class TransactionBuilder
{
    private const int MaxAttempts = 200;
    private const int RetryDelayMs = 50;

    private readonly SurgewaveNativeClient _client;
    private readonly string _transactionalId;
    private int _timeoutMs = 60000;
    private long _producerId;
    private short _producerEpoch;

    // Whether the coordinator has heard of the current transaction: a partition or a group was added. A transaction
    // it never heard of has nothing to end — the broker refuses EndTxn for it with INVALID_TXN_STATE, as Kafka does —
    // so it completes here, as the Java producer completes it without a request (#218).
    private bool _started;
    private readonly HashSet<(string Topic, int Partition)> _partitions = [];

    internal TransactionBuilder(SurgewaveNativeClient client, string transactionalId)
    {
        _client = client;
        _transactionalId = transactionalId;
    }

    /// <summary>
    /// Set the transaction timeout.
    /// </summary>
    public TransactionBuilder WithTimeout(TimeSpan timeout)
    {
        _timeoutMs = (int)timeout.TotalMilliseconds;
        return this;
    }

    /// <summary>
    /// Initialize the producer ID and begin the transaction.
    /// </summary>
    public async Task<TransactionBuilder> InitAsync(CancellationToken cancellationToken = default)
    {
        var result = await OnceThePreviousIsOverAsync(
            () => _client.Transactions.InitProducerIdAsync(_transactionalId, _timeoutMs, cancellationToken),
            r => r.ErrorCode, cancellationToken);
        if (result.ErrorCode != SurgewaveErrorCode.None)
        {
            throw new InvalidOperationException(
                $"Failed to initialize transaction: {result.ErrorCode}", new ProtocolException(SurgewaveOpCode.InitProducerId, result.ErrorCode));
        }
        _producerId = result.ProducerId;
        _producerEpoch = result.ProducerEpoch;
        return this;
    }

    /// <summary>
    /// Add partitions to the transaction.
    /// </summary>
    public Task<Dictionary<string, List<PartitionTxnResult>>> AddPartitionsAsync(
        Dictionary<string, List<int>> topics,
        CancellationToken cancellationToken = default)
    {
        _started = true;
        return _client.Transactions.AddPartitionsToTxnAsync(_transactionalId, _producerId, _producerEpoch, topics, cancellationToken);
    }

    /// <summary>
    /// Send messages to a partition as part of the transaction: a consumer with
    /// <see cref="Consumer.IsolationLevel.ReadCommitted"/> receives them once the transaction is committed, and never if
    /// it is aborted. The partition is added to the transaction if it is not in it yet. One call at a time.
    /// </summary>
    /// <returns>The offset of the first message.</returns>
    public async Task<long> SendBatchAsync(
        string topic, int partition,
        IReadOnlyList<(byte[]? Key, byte[] Value, IReadOnlyDictionary<string, byte[]>? Headers)> messages,
        CancellationToken cancellationToken = default)
    {
        if (messages.Count == 0)
            return -1;

        if (!_partitions.Contains((topic, partition)))
        {
            var added = await OnceThePreviousIsOverAsync(
                () => AddPartitionsAsync(new() { [topic] = [partition] }, cancellationToken), ErrorOf, cancellationToken);
            if (ErrorOf(added) is var refused and not SurgewaveErrorCode.None)
                throw new ProtocolException(SurgewaveOpCode.AddPartitionsToTxn, refused);
            _partitions.Add((topic, partition));
        }

        return await _client.Messaging.SendBatchAsync(
            topic, partition, messages, (_transactionalId, _producerId, _producerEpoch), timestamps: null, cancellationToken);
    }

    /// <summary>
    /// Send one message as part of the transaction, see <see cref="SendBatchAsync"/>.
    /// </summary>
    public Task<long> SendAsync(
        string topic, int partition, byte[]? key, byte[] value, IReadOnlyDictionary<string, byte[]>? headers = null,
        CancellationToken cancellationToken = default)
        => SendBatchAsync(topic, partition, [(key, value, headers)], cancellationToken);

    private static SurgewaveErrorCode ErrorOf(Dictionary<string, List<PartitionTxnResult>> results)
        => results.Values.SelectMany(p => p).Select(p => p.ErrorCode).FirstOrDefault(e => e != SurgewaveErrorCode.None);

    // The broker answers a commit when its outcome is decided, and refuses the next transaction until that is written to
    // every partition.
    private static async Task<T> OnceThePreviousIsOverAsync<T>(
        Func<Task<T>> request, Func<T, SurgewaveErrorCode> errorOf, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var result = await request().ConfigureAwait(false);
                if (errorOf(result) != SurgewaveErrorCode.ConcurrentTransactions || attempt == MaxAttempts)
                    return result;
            }
            catch (SurgewaveProtocolException ex) when (ex.ErrorCode == SurgewaveErrorCode.ConcurrentTransactions && attempt < MaxAttempts)
            {
                // Asked again below.
            }

            await Task.Delay(RetryDelayMs, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Commit the transaction. One that added nothing completes without a request.
    /// </summary>
    public Task<SurgewaveErrorCode> CommitAsync(CancellationToken cancellationToken = default) => EndAsync(commit: true, cancellationToken);

    /// <summary>
    /// Abort the transaction. One that added nothing completes without a request.
    /// </summary>
    public Task<SurgewaveErrorCode> AbortAsync(CancellationToken cancellationToken = default) => EndAsync(commit: false, cancellationToken);

    private async Task<SurgewaveErrorCode> EndAsync(bool commit, CancellationToken cancellationToken)
    {
        if (!_started)
            return SurgewaveErrorCode.None;

        var result = await _client.Transactions.EndTxnAsync(_transactionalId, _producerId, _producerEpoch, commit, cancellationToken);
        if (result == SurgewaveErrorCode.None)
        {
            _started = false; // the next transaction starts with its first partition or group
            _partitions.Clear();
        }
        return result;
    }

    /// <summary>
    /// Send consumer group offsets to the transaction.
    /// This atomically commits consumer offsets as part of the transaction.
    /// </summary>
    /// <param name="groupId">The consumer group ID.</param>
    /// <param name="offsets">Dictionary of topic to partition offsets.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Dictionary of results per topic/partition.</returns>
    public Task<Dictionary<string, List<PartitionTxnResult>>> SendOffsetsToTransactionAsync(
        string groupId,
        Dictionary<string, List<(int Partition, long Offset, string? Metadata)>> offsets,
        CancellationToken cancellationToken = default)
        => SendOffsetsToTransactionAsync(groupId, offsets, memberId: null, generation: -1, cancellationToken);

    /// <summary>
    /// Sends the offsets as a member of the group: the broker refuses them once the group has given the member's
    /// partitions to another.
    /// </summary>
    internal async Task<Dictionary<string, List<PartitionTxnResult>>> SendOffsetsToTransactionAsync(
        string groupId,
        Dictionary<string, List<(int Partition, long Offset, string? Metadata)>> offsets,
        string? memberId,
        int generation,
        CancellationToken cancellationToken)
    {
        // First, add the consumer group to the transaction
        _started = true;
        var addResult = await OnceThePreviousIsOverAsync(
            () => _client.Transactions.AddOffsetsToTxnAsync(_transactionalId, _producerId, _producerEpoch, groupId, cancellationToken),
            error => error, cancellationToken);

        if (addResult != SurgewaveErrorCode.None)
        {
            throw new InvalidOperationException(
                $"Failed to add offsets to transaction: {addResult}", new ProtocolException(SurgewaveOpCode.AddOffsetsToTxn, addResult));
        }

        // Convert to TxnOffsetCommit format
        var commitTopics = new Dictionary<string, List<Protocol.Native.Payloads.Transactions.TxnOffsetCommitPartition>>();
        foreach (var (topic, partitionOffsets) in offsets)
        {
            var partitions = new List<Protocol.Native.Payloads.Transactions.TxnOffsetCommitPartition>();
            foreach (var (partition, offset, metadata) in partitionOffsets)
            {
                partitions.Add(new Protocol.Native.Payloads.Transactions.TxnOffsetCommitPartition
                {
                    Partition = partition,
                    CommittedOffset = offset,
                    Metadata = metadata
                });
            }
            commitTopics[topic] = partitions;
        }

        // Commit the offsets within the transaction
        return await _client.Transactions.TxnOffsetCommitAsync(
            _transactionalId, groupId, _producerId, _producerEpoch, commitTopics, memberId, generation, cancellationToken);
    }

    /// <summary>
    /// Send consumer group offsets to the transaction using TopicPartition format.
    /// This atomically commits consumer offsets as part of the transaction.
    /// </summary>
    /// <param name="groupId">The consumer group ID.</param>
    /// <param name="offsets">Dictionary of TopicPartition to offset.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task<Dictionary<string, List<PartitionTxnResult>>> SendOffsetsToTransactionAsync(
        string groupId,
        IDictionary<TopicPartition, long> offsets,
        CancellationToken cancellationToken = default)
    {
        // Group offsets by topic
        var grouped = new Dictionary<string, List<(int Partition, long Offset, string? Metadata)>>();
        foreach (var (tp, offset) in offsets)
        {
            if (!grouped.TryGetValue(tp.Topic, out var list))
            {
                list = [];
                grouped[tp.Topic] = list;
            }
            list.Add((tp.Partition, offset, null));
        }

        return await SendOffsetsToTransactionAsync(groupId, grouped, cancellationToken);
    }
}
