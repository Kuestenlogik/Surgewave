using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Benchmarks.Unit;

/// <summary>
/// The Kafka produce ingress path end to end from the request to the appended offset, on the File
/// engine.
///
/// <para>Until now the only gated produce number was <c>Parse_ProduceRequest</c> — the broker side
/// of the hot path was unmeasured, so any change to it landed unguarded. Durability work (#122) adds
/// decisions to exactly this method, and the contract for that work is that acks=0 and acks=1 pay
/// nothing: the acks comparison is hoisted once per request and the gate is never dereferenced
/// unless the client asked for acks=all. <c>Produce_AcksLeader</c> is the number that must not
/// move — in allocation at all, and in time beyond noise.</para>
///
/// <para><c>Produce_AcksAll</c> is measured against a gate that always admits, so it prices the
/// decision itself rather than any replication wait. Eight partitions are measured separately
/// because the decision sits inside the per-partition loop.</para>
///
/// <para>The produce path checks a batch's records before it appends them (#323): each record's length and offset
/// delta, behind the codec where the batch is compressed. One record of 8 KiB prices next to nothing of that, so
/// the same 8 KiB are also measured as 128 records, uncompressed and behind LZ4 and Zstandard — the walk, and the
/// decompression the walk needs.</para>
/// </summary>
[SimpleJob(RuntimeMoniker.HostProcess)]
[MemoryDiagnoser]
[BenchmarkCategory("Unit", "Protocol", "Produce")]
public class KafkaProduceBenchmarks
{
    private const string Topic = "produce-bench";
    private const int BatchPayloadBytes = 8 * 1024;

    private string _dataDir = null!;
    private LogManager _logManager = null!;
    private OffsetStore _offsetStore = null!;
    private Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog _transactionStateStore = null!;
    private TransactionCoordinator _transactionCoordinator = null!;
    private QuotaManager _quotaManager = null!;
    private DataApiHandler _handler = null!;
    private RequestContext _context = null!;
    private ProduceRequest _acksLeaderOnePartition = null!;
    private ProduceRequest _acksAllOnePartition = null!;
    private ProduceRequest _acksLeaderEightPartitions = null!;
    private ProduceRequest _manyRecords = null!;
    private ProduceRequest _manyRecordsLz4 = null!;
    private ProduceRequest _manyRecordsZstd = null!;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-produce-bench-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_dataDir);

        _logManager = new LogManager(_dataDir, FileLogSegmentFactory.Create(), persistTopicsToFile: false);
        await _logManager.CreateTopicAsync(Topic, partitionCount: 8);

        var config = new BrokerConfig();
        _offsetStore = OffsetStore.InMemory();
        _transactionStateStore = Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog.InMemory();
        _transactionCoordinator = new TransactionCoordinator(
            new ProducerStateManager(), _logManager, new TransactionIndex(), _offsetStore, _transactionStateStore,
            NullLogger<TransactionCoordinator>.Instance);
        _quotaManager = new QuotaManager(config.Quotas, NullLogger<QuotaManager>.Instance);

        _handler = new DataApiHandler(
            config,
            _logManager,
            _transactionCoordinator,
            _quotaManager,
            new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance),
            aclAuthorizer: null,
            deduplicationManager: null,
            delayIndex: null,
            ttlIndex: null,
            metrics: null,
            NullLogger<DataApiHandler>.Instance);
        _handler.SetCommitGate(new AlwaysAdmitGate());

        _context = new RequestContext { ConnectionState = new ConnectionState("produce-bench"), ClientId = "produce-bench" };
        _acksLeaderOnePartition = CreateProduceRequest(acks: 1, partitionCount: 1);
        _acksAllOnePartition = CreateProduceRequest(acks: -1, partitionCount: 1);
        _acksLeaderEightPartitions = CreateProduceRequest(acks: 1, partitionCount: 8);
        _manyRecords = CreateProduceRequest(acks: 1, partitionCount: 1, ManyRecords, KafkaConstants.Compression.None);
        _manyRecordsLz4 = CreateProduceRequest(acks: 1, partitionCount: 1, ManyRecords, KafkaConstants.Compression.Lz4);
        _manyRecordsZstd = CreateProduceRequest(acks: 1, partitionCount: 1, ManyRecords, KafkaConstants.Compression.Zstd);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _quotaManager.Dispose();
        _logManager.Dispose();
        _offsetStore.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
    }

    [Benchmark(Baseline = true)]
    public async Task<long> Produce_AcksLeader()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_acksLeaderOnePartition, _context, CancellationToken.None);
        return response.Responses[0].PartitionResponses[0].BaseOffset;
    }

    [Benchmark]
    public async Task<long> Produce_AcksAll()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_acksAllOnePartition, _context, CancellationToken.None);
        return response.Responses[0].PartitionResponses[0].BaseOffset;
    }

    [Benchmark]
    public async Task<long> Produce_AcksLeader_EightPartitions()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_acksLeaderEightPartitions, _context, CancellationToken.None);
        long last = 0;
        foreach (var partition in response.Responses[0].PartitionResponses)
            last = partition.BaseOffset;
        return last;
    }

    [Benchmark]
    public async Task<long> Produce_AcksLeader_128Records()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_manyRecords, _context, CancellationToken.None);
        return response.Responses[0].PartitionResponses[0].BaseOffset;
    }

    [Benchmark]
    public async Task<long> Produce_AcksLeader_128Records_Lz4()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_manyRecordsLz4, _context, CancellationToken.None);
        return response.Responses[0].PartitionResponses[0].BaseOffset;
    }

    [Benchmark]
    public async Task<long> Produce_AcksLeader_128Records_Zstd()
    {
        var response = (ProduceResponse)await _handler.HandleAsync(_manyRecordsZstd, _context, CancellationToken.None);
        return response.Responses[0].PartitionResponses[0].BaseOffset;
    }

    private static ProduceRequest CreateProduceRequest(
        short acks, int partitionCount, int records = 1, int compression = KafkaConstants.Compression.None)
    {
        var batch = CreateRecordBatch(records, BatchPayloadBytes / records, compression);
        if (ProducedBatchValidator.Validate(batch, compactedTopic: false) is { } refusal)
            throw new InvalidOperationException($"The benchmark's batch is one the broker refuses: {refusal.Message}");
        var partitions = new List<ProduceRequest.PartitionProduceData>(partitionCount);
        for (var partition = 0; partition < partitionCount; partition++)
        {
            partitions.Add(new ProduceRequest.PartitionProduceData
            {
                Index = partition,
                Records = batch
            });
        }

        return new ProduceRequest
        {
            ApiKey = ApiKey.Produce,
            ApiVersion = 9,
            CorrelationId = 1,
            ClientId = "produce-bench",
            RequiredAcks = acks,
            TimeoutMs = 30_000,
            TopicData = [new ProduceRequest.TopicProduceData { Name = Topic, PartitionData = partitions }]
        };
    }

    private const int ManyRecords = 128;

    /// <summary>
    /// A batch as a producer writes it: <paramref name="records"/> records with a value of
    /// <paramref name="valueBytes"/> each, the records section behind <paramref name="compression"/>.
    /// </summary>
    /// <remarks>
    /// Built by the broker's own serializer, so it is a batch the produce path takes: it checks the records against
    /// the header (#323), and a batch it refuses measures the refusal. The values are half random, half zeros, so a
    /// codec has something to do in both directions.
    /// </remarks>
    private static byte[] CreateRecordBatch(int records, int valueBytes, int compression)
    {
        var messages = new List<Message>(records);
        for (var index = 0; index < records; index++)
        {
            var value = new byte[valueBytes];
            Random.Shared.NextBytes(value.AsSpan(0, valueBytes / 2));
            messages.Add(new Message { Offset = index, Timestamp = 1_700_000_000_000, Key = new byte[] { (byte)index }, Value = value, Headers = ReadOnlyMemory<byte>.Empty });
        }

        var batch = new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance).SerializeMessages(messages);
        if (compression != KafkaConstants.Compression.None)
        {
            var section = CompressionCodec.Compress(batch[KafkaConstants.RecordBatch.HeaderSize..], compression);
            var compressed = new byte[KafkaConstants.RecordBatch.HeaderSize + section.Length];
            batch.AsSpan(0, KafkaConstants.RecordBatch.HeaderSize).CopyTo(compressed);
            section.CopyTo(compressed, KafkaConstants.RecordBatch.HeaderSize);
            BinaryPrimitives.WriteInt32BigEndian(compressed.AsSpan(KafkaConstants.RecordBatch.LengthOffset), compressed.Length - 12);
            var attributes = BinaryPrimitives.ReadInt16BigEndian(compressed.AsSpan(KafkaConstants.RecordBatch.AttributesOffset));
            BinaryPrimitives.WriteInt16BigEndian(
                compressed.AsSpan(KafkaConstants.RecordBatch.AttributesOffset), (short)((ushort)attributes | (uint)compression));
            batch = compressed;
        }

        // The produce path appends with BatchCrcMode.Validate, so the batch has to carry a CRC that matches its own
        // bytes — a benchmark batch that fails validation measures the throw.
        BinaryPrimitives.WriteUInt32BigEndian(
            batch.AsSpan(KafkaConstants.RecordBatch.CrcOffset), Crc32C.Compute(batch.AsSpan(KafkaConstants.RecordBatch.CrcStartOffset)));
        return batch;
    }

    /// <summary>
    /// Prices the durability decision without pricing replication: the wait is not part of this
    /// increment, and a gate that refused would measure the error path instead of the hot one.
    /// </summary>
    private sealed class AlwaysAdmitGate : IPartitionCommitGate
    {
        public bool CanAdmitDurableWrite(in TopicPartition partition) => true;
    }
}
