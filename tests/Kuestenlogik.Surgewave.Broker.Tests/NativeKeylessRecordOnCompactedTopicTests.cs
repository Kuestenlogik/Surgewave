using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The native protocol refuses a record without a key for a compacted topic (#329), as the Kafka produce path does
/// (#323): the broker writes the record batch on this path, and wrote one that compaction has no place for.
/// </summary>
/// <remarks>
/// A broker in the process, asked with the native client's TCP transport, so the answer is what a client gets. The
/// bound on each wait is how long a test may take to fail.
/// </remarks>
public sealed class NativeKeylessRecordOnCompactedTopicTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private const string Compacted = "latest-by-key";
    private const string Plain = "every-record";

    private SurgewaveRuntime _runtime = null!;
    private TcpTransport _client = null!;

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _runtime = await SurgewaveRuntime.CreateBuilder()
            .WithPort(0)
            .WithStorageEngine(StorageEngines.Memory)
            .Build()
            .StartAsync(ct);
        await _runtime.LogManager.CreateTopicAsync(
            Compacted, 1, config: new Dictionary<string, string> { ["cleanup.policy"] = "compact" }, cancellationToken: ct);
        await _runtime.LogManager.CreateTopicAsync(Plain, 1, cancellationToken: ct);

        _client = new TcpTransport(new TransportOptions { Host = "127.0.0.1", Port = _runtime.Port, EnableCompression = false });
        await _client.ConnectAsync(ct).AsTask().WaitAsync(Bound, ct);
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
        await _runtime.DisposeAsync();
    }

    [Theory]
    [InlineData(SurgewaveOpCode.Produce)]
    [InlineData(SurgewaveOpCode.ProduceBatch)]
    public async Task ARecordWithoutAKeyIsRefusedAndNoneOfTheRequestIsAppended(SurgewaveOpCode opCode)
    {
        // The second of three has no key: the first is not appended either.
        var (header, payload) = await SendAsync(opCode, Compacted, "a", null, "c");

        Assert.Equal(SurgewaveErrorCode.InvalidRecord, ErrorOf(opCode, header, payload));
        Assert.Equal(0, NextOffset(Compacted));
        if (opCode == SurgewaveOpCode.Produce)
            Assert.Contains(CompactedTopicKeys.Refusal, ReadErrorMessage(payload), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(SurgewaveOpCode.Produce)]
    [InlineData(SurgewaveOpCode.ProduceBatch)]
    public async Task RecordsWithKeysAreAppended(SurgewaveOpCode opCode)
    {
        var (header, payload) = await SendAsync(opCode, Compacted, "a", "b");

        Assert.Equal(SurgewaveErrorCode.None, ErrorOf(opCode, header, payload));
        Assert.Equal(2, NextOffset(Compacted));
    }

    [Theory]
    [InlineData(SurgewaveOpCode.Produce)]
    [InlineData(SurgewaveOpCode.ProduceBatch)]
    public async Task ATopicThatIsNotCompactedTakesARecordWithoutAKey(SurgewaveOpCode opCode)
    {
        var (header, payload) = await SendAsync(opCode, Plain, new string?[] { null });

        Assert.Equal(SurgewaveErrorCode.None, ErrorOf(opCode, header, payload));
        Assert.Equal(1, NextOffset(Plain));
    }

    private long NextOffset(string topic) =>
        _runtime.LogManager.GetLog(new TopicPartition { Topic = topic, Partition = 0 })?.NextOffset ?? 0;

    // Produce answers a refusal in the header; ProduceBatch answers per partition: topics, then for the one topic its
    // name, its partitions, and for the one partition its index, its error and its base offset.
    private static SurgewaveErrorCode ErrorOf(SurgewaveOpCode opCode, SurgewaveResponseHeader header, ReadOnlyMemory<byte> payload)
    {
        if (opCode == SurgewaveOpCode.Produce || header.ErrorCode != SurgewaveErrorCode.None)
            return header.ErrorCode;

        var span = payload.Span;
        Assert.Equal(1, BinaryPrimitives.ReadInt16BigEndian(span));
        var at = 2;
        at += 2 + BinaryPrimitives.ReadInt16BigEndian(span[at..]);
        Assert.Equal(1, BinaryPrimitives.ReadInt32BigEndian(span[at..]));
        at += 4 + 4;
        var error = (SurgewaveErrorCode)BinaryPrimitives.ReadInt16BigEndian(span[at..]);
        // The partition's answer is there in full: its base offset follows its error, and nothing after that.
        Assert.Equal(at + 2 + 8, span.Length);
        return error;
    }

    // Both requests are laid out alike: topic, partition, the number of records, and for each its key, its value and
    // its headers, of which there are none.
    private async Task<(SurgewaveResponseHeader Header, ReadOnlyMemory<byte> Payload)> SendAsync(
        SurgewaveOpCode opCode, string topic, params string?[] keys)
    {
        var body = new List<byte>();
        Int16(body, (short)topic.Length);
        body.AddRange(Encoding.ASCII.GetBytes(topic));
        Int32(body, 0);
        Int32(body, keys.Length);
        foreach (var key in keys)
        {
            Int32(body, key?.Length ?? -1);
            if (key is not null)
                body.AddRange(Encoding.ASCII.GetBytes(key));
            var value = Encoding.ASCII.GetBytes("value");
            Int32(body, value.Length);
            body.AddRange(value);
            Int32(body, 0);
        }

        var (header, payload) = await _client.SendRequestAsync(opCode, body.ToArray())
            .AsTask().WaitAsync(Bound, TestContext.Current.CancellationToken);
        return (header, payload.ToArray());
    }

    private static string ReadErrorMessage(ReadOnlyMemory<byte> payload)
    {
        var length = BinaryPrimitives.ReadInt16BigEndian(payload.Span);
        return Encoding.UTF8.GetString(payload.Span.Slice(2, length));
    }

    private static void Int16(List<byte> to, short value)
    {
        Span<byte> bytes = stackalloc byte[2];
        BinaryPrimitives.WriteInt16BigEndian(bytes, value);
        to.AddRange(bytes);
    }

    private static void Int32(List<byte> to, int value)
    {
        Span<byte> bytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(bytes, value);
        to.AddRange(bytes);
    }
}
