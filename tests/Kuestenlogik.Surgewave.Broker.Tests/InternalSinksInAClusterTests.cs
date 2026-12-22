using Kuestenlogik.Surgewave.Broker.Audit;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The broker's own records go where their partition is led (#233): one of another broker's was written to the local
/// log, past replication, where no consumer reads it.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class InternalSinksInAClusterTests : IDisposable
{
    private readonly LogManager _logManager = TestLogManager.CreateInMemory();
    private readonly Leaders _leaders = new();

    public InternalSinksInAClusterTests() => _logManager.RouteAppends(_leaders);

    public void Dispose() => _logManager.Dispose();

    [Fact]
    public async Task ARecordForAPartitionLedHereIsAppendedHere()
    {
        Assert.Equal(0, await AuditSink().WriteAsync([AnEvent()], TestContext.Current.CancellationToken));

        Assert.Equal(1, _logManager.GetLog(At("audit"))!.NextOffset);
        Assert.Empty(_leaders.Handed);
    }

    [Fact]
    public async Task ARecordForAPartitionLedElsewhereIsHandedToItsLeader()
    {
        _leaders.Elsewhere = true;
        _leaders.Offset = 41;

        Assert.Equal(41, await AuditSink().WriteAsync([AnEvent()], TestContext.Current.CancellationToken));

        Assert.Equal([At("audit")], _leaders.Handed);
        Assert.Equal(0, _logManager.GetLog(At("audit"))!.NextOffset);
    }

    [Fact]
    public async Task ARecordNoLeaderTookIsNotReportedAsWritten()
    {
        _leaders.Elsewhere = true;

        Assert.Equal(-1, await AuditSink().WriteAsync([AnEvent()], TestContext.Current.CancellationToken));
        await Assert.ThrowsAsync<NotAppendedAtLeaderException>(async () =>
            await _logManager.AppendAtLeaderAsync(At("audit"), TestRecordBatch.Create(1), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ADeadLetterGoesToTheLeaderOfItsTopic()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync("orders", 1, cancellationToken: ct);
        await _logManager.AppendBatchAsync(At("orders"), TestRecordBatch.Create(1), ct);
        _leaders.Elsewhere = true;
        _leaders.Offset = 0;
        using var dlq = new DlqManager(
            new DlqManagerConfig { Enabled = true, MaxRetries = 0, AutoCreateTopics = true }, _logManager, null, null, NullLogger<DlqManager>.Instance);

        Assert.True(await dlq.HandleNackAsync("orders", 0, 0, ct));

        Assert.Equal([At("orders.DLQ")], _leaders.Handed);
    }

    private static TopicPartition At(string topic) => new() { Topic = topic, Partition = 0 };

    private static AuditEvent AnEvent() => new() { EventId = "1", EventType = AuditEventType.AuthenticationSuccess, BrokerId = 1 };

    private AuditTopicSink AuditSink() => new(
        _logManager,
        new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance),
        new AuditConfig { Enabled = true, TopicSinkEnabled = true, TopicName = "audit" },
        NullLogger<AuditTopicSink>.Instance);

    private sealed class Leaders : IPartitionLeaders
    {
        public bool Elsewhere { get; set; }
        public long? Offset { get; set; }
        public List<TopicPartition> Handed { get; } = [];

        public int LocalBrokerId => 1;

        public bool IsNotLedHere(TopicPartition partition) => Elsewhere;

        public Task<long?> AppendAtLeaderAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
        {
            Handed.Add(partition);
            return Task.FromResult(Offset);
        }
    }
}
