using System.Buffers.Binary;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Jobs;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Benchmarks.Unit;

/// <summary>
/// What checking a produced batch's records costs by itself (#323), next to the checksum the produce path already
/// computes over the same bytes.
/// </summary>
/// <remarks>
/// <see cref="KafkaProduceBenchmarks"/> measures the whole produce path, where an append to a file is a hundred
/// microseconds and more and the check does not show. Here it is alone: 8 KiB as one record and as 128, the 128
/// uncompressed and behind each codec, where the check has to decompress the records to read them.
/// </remarks>
[SimpleJob(RuntimeMoniker.HostProcess)]
[MemoryDiagnoser]
[BenchmarkCategory("Unit", "Protocol", "Produce")]
public class ProducedBatchValidationBenchmarks
{
    private const int PayloadBytes = 8 * 1024;
    private const int ManyRecords = 128;

    private byte[] _oneRecord = null!;
    private byte[] _manyRecords = null!;
    private byte[] _manyRecordsGzip = null!;
    private byte[] _manyRecordsSnappy = null!;
    private byte[] _manyRecordsLz4 = null!;
    private byte[] _manyRecordsZstd = null!;

    [GlobalSetup]
    public void Setup()
    {
        _oneRecord = CreateRecordBatch(1, KafkaConstants.Compression.None);
        _manyRecords = CreateRecordBatch(ManyRecords, KafkaConstants.Compression.None);
        _manyRecordsGzip = CreateRecordBatch(ManyRecords, KafkaConstants.Compression.Gzip);
        _manyRecordsSnappy = CreateRecordBatch(ManyRecords, KafkaConstants.Compression.Snappy);
        _manyRecordsLz4 = CreateRecordBatch(ManyRecords, KafkaConstants.Compression.Lz4);
        _manyRecordsZstd = CreateRecordBatch(ManyRecords, KafkaConstants.Compression.Zstd);
    }

    [Benchmark(Baseline = true)]
    public uint Checksum_128Records() => Crc32C.Compute(_manyRecords.AsSpan(KafkaConstants.RecordBatch.CrcStartOffset));

    [Benchmark]
    public bool Validate_OneRecord() => ProducedBatchValidator.Validate(_oneRecord, compactedTopic: true) is null;

    [Benchmark]
    public bool Validate_128Records() => ProducedBatchValidator.Validate(_manyRecords, compactedTopic: true) is null;

    [Benchmark]
    public bool Validate_128Records_Gzip() => ProducedBatchValidator.Validate(_manyRecordsGzip, compactedTopic: true) is null;

    [Benchmark]
    public bool Validate_128Records_Snappy() => ProducedBatchValidator.Validate(_manyRecordsSnappy, compactedTopic: true) is null;

    [Benchmark]
    public bool Validate_128Records_Lz4() => ProducedBatchValidator.Validate(_manyRecordsLz4, compactedTopic: true) is null;

    [Benchmark]
    public bool Validate_128Records_Zstd() => ProducedBatchValidator.Validate(_manyRecordsZstd, compactedTopic: true) is null;

    // As KafkaProduceBenchmarks builds its batches: the broker's own serializer, values half random and half zeros.
    private static byte[] CreateRecordBatch(int records, int compression)
    {
        var messages = new List<Message>(records);
        for (var index = 0; index < records; index++)
        {
            var value = new byte[PayloadBytes / records];
            Random.Shared.NextBytes(value.AsSpan(0, value.Length / 2));
            messages.Add(new Message
            {
                Offset = index,
                Timestamp = 1_700_000_000_000,
                Key = new byte[] { (byte)index },
                Value = value,
                Headers = ReadOnlyMemory<byte>.Empty,
            });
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

        if (ProducedBatchValidator.Validate(batch, compactedTopic: true) is { } refusal)
            throw new InvalidOperationException($"The benchmark's batch is one the broker refuses: {refusal.Message}");
        return batch;
    }
}
