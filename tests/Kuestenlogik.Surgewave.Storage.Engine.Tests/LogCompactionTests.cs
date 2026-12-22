using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

using ProducerBatch = Kuestenlogik.Surgewave.Testing.TestRecordBatch;

/// <summary>
/// What is left of a log after compaction, as a reader sees it: on the log that is open, and on one opened again.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class LogCompactionTests : IDisposable
{
    private static readonly TopicPartition Partition = new() { Topic = "compacted", Partition = 0 };

    private readonly string _directory = Path.Combine(Path.GetTempPath(), "surgewave-compaction-tests", Guid.NewGuid().ToString("N"));
    private readonly List<PartitionLog> _logs = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task TheLatestValueOfAKeyStays_WithItsOffsetTimestampAndHeaders()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1"), R("b", "1", delta: 5, header: "h1"), R("a", "2", delta: 7, header: "h2")));
        await AppendAsync(log, Batch(R("c", "1", delta: 3)));
        await CloseSegmentAsync(log);

        var result = await CompactAsync(log);

        Assert.Equal(1, result.RecordsRemoved);
        Assert.True(result.BytesRemoved > 0);
        string[] expected = ["1:b=1@5[h1]", "2:a=2@7[h2]", "3:c=1@3[]", "4:last=1@0[]"];
        Assert.Equal(expected, await ReadAllAsync(log));
        Assert.Equal(expected, await ReadAllAsync(Reopen(log)));
    }

    [Theory]
    [InlineData(KafkaConstants.Compression.None)]
    [InlineData(KafkaConstants.Compression.Gzip)]
    [InlineData(KafkaConstants.Compression.Snappy)]
    [InlineData(KafkaConstants.Compression.Lz4)]
    [InlineData(KafkaConstants.Compression.Zstd)]
    public async Task ABatchKeepsItsCodec(int codec)
    {
        var log = Open();
        await AppendAsync(log, Batch(codec: codec, records: [R("a", "1"), R("a", "2"), R("b", "1", delta: 4)]));
        await CloseSegmentAsync(log);

        Assert.Equal(1, (await CompactAsync(log)).RecordsRemoved);

        var batch = (await log.ReadBatchesAsync(0, cancellationToken: Ct))[0];
        Assert.Equal(codec, CompressionCodec.GetCompressionTypeFromBatch(batch));
        Assert.True(RecordBatchValidator.ValidateCrc(batch, out _, out _));
        Assert.Equal(ProducerBatch.Timestamp + 4, BinaryPrimitives.ReadInt64BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.MaxTimestampOffset)));
        Assert.Equal(["1:a=2@0[]", "2:b=1@4[]", "3:last=1@0[]"], await ReadAllAsync(log));
    }

    [Fact]
    public async Task ARecordWithoutAKeyStays()
    {
        var log = Open();
        await AppendAsync(log, Batch(R(null, "1"), R(null, "2"), R("a", "1"), R("a", "2")));
        await CloseSegmentAsync(log);

        await CompactAsync(log);

        Assert.Equal(["0:=1@0[]", "1:=2@0[]", "3:a=2@0[]", "4:last=1@0[]"], await ReadAllAsync(log));
    }

    [Fact]
    public async Task ATombstoneStaysForItsRetention_AndThenGoesWithWhatItDeletes()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1"), R("a", null)));
        await CloseSegmentAsync(log);

        // Written now by the clock of the test: the timestamps of the batches lie years back.
        var age = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - ProducerBatch.Timestamp;
        await CompactAsync(log, new CompactionConfig { DeleteRetentionMs = age + 3_600_000 });
        Assert.Equal(["1:a=null@0[]", "2:last=1@0[]"], await ReadAllAsync(log));

        await CompactAsync(log, new CompactionConfig { DeleteRetentionMs = age - 3_600_000 });
        Assert.Equal(["2:last=1@0[]"], await ReadAllAsync(log));
    }

    [Fact]
    public async Task ARecordYoungerThanTheLag_SupersedesNothing()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1")));
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - ProducerBatch.Timestamp;
        await AppendAsync(log, Batch(R("a", "2", delta: now)));
        await CloseSegmentAsync(log);

        Assert.Equal(0, (await CompactAsync(log, new CompactionConfig { MinCompactionLagMs = 3_600_000 })).RecordsRemoved);
        Assert.Equal(1, (await CompactAsync(log)).RecordsRemoved);
    }

    [Fact]
    public async Task OnlyACommittedRecordSupersedesAnother()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("committed", "old"), R("aborted", "old"), R("open", "old")));
        await AppendAsync(log, Batch(producerId: 1, records: [R("committed", "new")]));
        await AppendAsync(log, Batch(producerId: 2, records: [R("aborted", "new")]));
        await AppendAsync(log, Batch(producerId: 3, records: [R("open", "new")]));
        await AppendAsync(log, ControlBatchBuilder.BuildTransactionMarker(1, 0, KafkaConstants.ControlRecordType.Commit));
        await AppendAsync(log, ControlBatchBuilder.BuildTransactionMarker(2, 0, KafkaConstants.ControlRecordType.Abort));
        await CloseSegmentAsync(log);

        await CompactAsync(log);

        Assert.Equal(["1:aborted=old", "2:open=old", "3:committed=new", "5:open=new", "6:marker", "7:marker", "8:last=1"], await BrieflyAsync(log));

        // The open transaction commits: now its record supersedes the other.
        await AppendAsync(log, ControlBatchBuilder.BuildTransactionMarker(3, 0, KafkaConstants.ControlRecordType.Commit));
        await CloseSegmentAsync(log);
        await CompactAsync(log);

        Assert.Equal(["1:aborted=old", "3:committed=new", "5:open=new", "6:marker", "7:marker", "8:last=1", "9:marker", "10:last=1"], await BrieflyAsync(log));
    }

    [Fact]
    public async Task ATombstoneOutlivesAnOpenTransactionBeforeIt()
    {
        var log = Open();
        await AppendAsync(log, Batch(producerId: 1, records: [R("a", "1")]));
        await AppendAsync(log, Batch(R("a", null)));
        await CloseSegmentAsync(log);

        await CompactAsync(log);

        // The value may be committed on a replica that has not compacted it away.
        Assert.Equal(["1:a=null", "2:last=1"], await BrieflyAsync(log));
    }

    [Fact]
    public async Task ABatchThatCannotBeRead_StaysAsItIs()
    {
        var log = Open();
        var broken = ProducerBatch.Create(recordCount: 2, countInHeader: 3, lastOffsetDelta: 2);
        await AppendAsync(log, broken);
        await AppendAsync(log, Batch(R("a", "1"), R("a", "2")));
        await CloseSegmentAsync(log);

        await CompactAsync(log);

        var batches = await log.ReadBatchesAsync(0, cancellationToken: Ct);
        Assert.Equal(broken, batches[0]);
        Assert.Equal(1, BinaryPrimitives.ReadInt32BigEndian(batches[1].AsSpan(KafkaConstants.RecordBatch.RecordsCountOffset)));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(200)]
    [InlineData(700)]
    public async Task AnOffsetInAGap_ReadsOnFromTheNextRecordThereIs(long maxSegmentBytes)
    {
        // A batch loses its end, others all their records, and with a small segment whole segments do.
        var log = Open(maxSegmentBytes: maxSegmentBytes);
        await AppendAsync(log, Batch(R("x", "1"), R("a", "1")));
        await AppendAsync(log, Batch(R("a", "2")));
        await AppendAsync(log, Batch(R("a", "3")));
        await AppendAsync(log, Batch(R("a", "4")));
        await AppendAsync(log, Batch(R("a", "5")));
        await AppendAsync(log, Batch(R("a", "6")));
        await AppendAsync(log, Batch(R("a", "7")));
        await AppendAsync(log, Batch(R("y", "1")));
        for (var other = 0; other < 12; other++) // enough to close the segment that holds these
            await AppendAsync(log, Batch(R("other" + other, "1")));

        await CompactAsync(log);

        for (var opened = log; _logs.Count <= 2; opened = Reopen(opened))
        {
            Assert.Equal(0, opened.LogStartOffset);
            for (var from = 0; from < opened.NextOffset; from++)
            {
                var expected = from is > 0 and < 7 ? 7 : from;
                Assert.Equal(expected, BaseOffset((await opened.ReadBatchesAsync(from, cancellationToken: Ct))[0]));
                Assert.Equal(expected, BaseOffset((await opened.ReadBatchesContiguousAsync(from, cancellationToken: Ct)).Data.Span));
                using var read = await opened.ReadContiguousAsync(from, cancellationToken: Ct);
                Assert.Equal(expected, BaseOffset(read.Data.Span));
            }
        }
    }

    [Fact]
    public async Task ALogWhoseFirstRecordsAreGone_StillStartsWhereItDid()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1")));
        await AppendAsync(log, Batch(R("a", "2")));
        await CloseSegmentAsync(log);

        await CompactAsync(log);

        Assert.Equal(0, Reopen(log).LogStartOffset);
    }

    [Fact]
    public async Task DeletedRecordsAreStillDeletedAfterARestart()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1")));
        await AppendAsync(log, Batch(R("b", "1")));

        log.DeleteRecordsToOffset(1);

        Assert.Equal(1, Reopen(log).LogStartOffset);
    }

    [Fact]
    public async Task AFollowerOfACompactedLog_EndsWhereItsLeaderDoes()
    {
        var leader = Open();
        await AppendAsync(leader, Batch(R("a", "1"), R("b", "1"), R("a", "2")));
        await AppendAsync(leader, Batch(R("a", "3"), R("c", "1")));
        await CloseSegmentAsync(leader);
        await CompactAsync(leader);

        var follower = Open("follower");
        foreach (var batch in await leader.ReadBatchesAsync(0, cancellationToken: Ct))
            await follower.AppendBatchAtOffsetAsync([.. batch], BaseOffset(batch), Ct);

        Assert.Equal(leader.NextOffset, follower.NextOffset);
        Assert.Equal(leader.NextOffset, Reopen(follower, "follower").NextOffset);
        Assert.Equal(await ReadAllAsync(leader), await ReadAllAsync(_logs[^1]));
    }

    [Fact]
    public async Task ABatchWithAGapInIt_SpansTheOffsetsItsRecordsDo()
    {
        // As a follower receives it: two records left of three, the last of them the third.
        var follower = Open();
        await follower.AppendBatchAtOffsetAsync(
            ProducerBatch.Create(recordCount: 2, offsetDeltaOf: index => index * 2, lastOffsetDelta: 2), 0, Ct);

        Assert.Equal(3, follower.NextOffset);
        Assert.Equal(3, Reopen(follower).NextOffset);
    }

    [Fact]
    public async Task ACompactionThatDidNotFinish_LeavesNothingBehind()
    {
        var log = Open();
        await AppendAsync(log, Batch(R("a", "1")));
        var unfinished = Path.Combine(_directory, "log", Partition.Topic, "partition-0", ".compacted");
        Directory.CreateDirectory(unfinished);
        await File.WriteAllTextAsync(Path.Combine(unfinished, "00000000000000000000.log"), "half", Ct);

        Assert.Equal(["0:a=1"], await BrieflyAsync(Reopen(log)));
        Assert.False(Directory.Exists(unfinished));
    }

    [Fact]
    public async Task ReadsGoOnWhileTheLogIsCompacted()
    {
        var log = Open(maxSegmentBytes: 2_000);
        var value = 0;
        for (; value < 400; value++)
            await AppendAsync(log, Batch(R("k" + value % 7, value.ToString(System.Globalization.CultureInfo.InvariantCulture))));

        using var stop = new CancellationTokenSource();
        var readers = Enumerable.Range(0, 3).Select(_ => Task.Run(async () =>
        {
            var rounds = 0;
            do
            {
                var latest = new Dictionary<string, string>();
                for (var next = 0L; next < 400;)
                {
                    var batches = await log.ReadBatchesAsync(next, 3_000, CancellationToken.None);
                    Assert.NotEmpty(batches);
                    foreach (var record in LogRecords.From(batches, next))
                        latest[Encoding.UTF8.GetString(record.Key.Span)] = Encoding.UTF8.GetString(record.Value.Span);
                    next = LogRecords.NextOffset(batches, next);
                }

                foreach (var key in Enumerable.Range(0, 7))
                    Assert.True(int.Parse(latest["k" + key], System.Globalization.CultureInfo.InvariantCulture) >= 393);
                rounds++;
            }
            while (!stop.IsCancellationRequested);

            return rounds;
        })).ToList();

        var removed = 0L;
        for (; value < 800; value++)
        {
            await AppendAsync(log, Batch(R("k" + value % 7, value.ToString(System.Globalization.CultureInfo.InvariantCulture))));
            if (value % 20 == 0)
                removed += (await CompactAsync(log)).RecordsRemoved;
        }

        await stop.CancelAsync();
        Assert.All(await Task.WhenAll(readers), rounds => Assert.True(rounds > 0));
        Assert.True(removed > 700, $"{removed} records removed");
    }

    public void Dispose()
    {
        _logs.ForEach(log => log.Dispose());
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, recursive: true);
    }

    private PartitionLog Open(string name = "log", long maxSegmentBytes = 1)
    {
        var log = new PartitionLog(Path.Combine(_directory, name), Partition, FileLogSegmentFactory.Create(), maxSegmentBytes);
        _logs.Add(log);
        return log;
    }

    private PartitionLog Reopen(PartitionLog log, string name = "log")
    {
        log.Dispose();
        return Open(name);
    }

    private static async Task AppendAsync(PartitionLog log, byte[] batch) => await log.AppendBatchAsync(batch, Ct);

    // A segment is closed by the batch after it: with the smallest segment there is, every batch has its own.
    private static Task CloseSegmentAsync(PartitionLog log) => AppendAsync(log, Batch(R("last", "1")));

    private static Task<CompactionResult> CompactAsync(PartitionLog log, CompactionConfig? config = null)
        => new LogCompactor(config).CompactAsync(log, Ct);

    private static async Task<List<string>> ReadAllAsync(PartitionLog log)
        => [.. (await RecordsAsync(log)).Select(record =>
            $"{record.Offset}:{Text(record.Key)}={Value(record)}@{record.Timestamp - ProducerBatch.Timestamp}[{HeaderOf(record)}]")];

    private static async Task<List<string>> BrieflyAsync(PartitionLog log)
    {
        var batches = await log.ReadBatchesAsync(log.LogStartOffset, cancellationToken: Ct);
        return [.. batches.SelectMany(batch => LogRecords.From([batch], 0) is { Count: > 0 } records
            ? records.Select(record => $"{record.Offset}:{Text(record.Key)}={Value(record)}")
            : [$"{BaseOffset(batch)}:marker"])];
    }

    private static async Task<List<Message>> RecordsAsync(PartitionLog log)
        => LogRecords.From(await log.ReadBatchesAsync(log.LogStartOffset, cancellationToken: Ct), 0);

    private static string Text(ReadOnlyMemory<byte> bytes) => Encoding.UTF8.GetString(bytes.Span);

    private static long BaseOffset(ReadOnlySpan<byte> batch) => BinaryPrimitives.ReadInt64BigEndian(batch);

    private static string Value(Message record) => record.Value.Length == 0 ? "null" : Text(record.Value);

    // The header's key: what is no letter or digit in the headers is a count or a length.
    private static string HeaderOf(Message record) => string.Concat(Text(record.Headers).Where(char.IsAsciiLetterOrDigit));

    private static TestRecord R(string? key, string? value, long delta = 0, string? header = null) => new(key, value, delta, header);

    private sealed record TestRecord(string? Key, string? Value, long Delta, string? Header);

    private static byte[] Batch(params TestRecord[] records) => Batch(producerId: -1, records: records);

    // A producer id makes the batch one of a transaction.
    private static byte[] Batch(TestRecord[] records, long producerId = -1, int codec = KafkaConstants.Compression.None)
    {
        var section = new List<byte>();
        for (var index = 0; index < records.Length; index++)
        {
            var record = new List<byte> { 0 };
            Varint(record, records[index].Delta);
            Varint(record, index);
            Field(record, records[index].Key);
            Field(record, records[index].Value);
            Varint(record, records[index].Header is null ? 0 : 1);
            if (records[index].Header is { } header)
            {
                Field(record, header);
                Field(record, null);
            }

            Varint(section, record.Count);
            section.AddRange(record);
        }

        var attributes = (short)(codec | (producerId >= 0 ? KafkaConstants.Attributes.IsTransactionalBit : 0));
        var batch = ProducerBatch.Create(
                records.Length, producerId: producerId, producerEpoch: 0, attributes: attributes, timestampDeltaOf: index => records[index].Delta)
            .AsSpan(0, KafkaConstants.RecordBatch.HeaderSize).ToArray()
            .Concat(CompressionCodec.Compress([.. section], codec)).ToArray();
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(KafkaConstants.RecordBatch.LengthOffset), batch.Length - 12);
        ProducerBatch.Stamp(batch);
        return batch;
    }

    private static void Field(List<byte> to, string? text)
    {
        Varint(to, text is null ? -1 : Encoding.UTF8.GetByteCount(text));
        to.AddRange(Encoding.UTF8.GetBytes(text ?? ""));
    }

    private static void Varint(List<byte> to, long value)
    {
        Span<byte> bytes = stackalloc byte[10];
        var raw = ZigZag.Encode(value);
        var length = 0;
        for (; raw >= 0x80; raw >>= 7)
            bytes[length++] = (byte)(raw | 0x80);
        bytes[length++] = (byte)raw;
        to.AddRange(bytes[..length]);
    }
}
