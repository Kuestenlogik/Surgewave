using System.Diagnostics;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Pipeline;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// A writer goes on in the call of the worker that wrote its batch. One that closes the logs there made the worker
/// wait for itself, until 30 seconds were over (#335).
/// </summary>
public sealed class WriteChannelPipelineTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWriterThatClosesTheLogsOnceItIsToldIsNotHeldUpByItsOwnWorker(bool refused)
    {
        var ct = TestContext.Current.CancellationToken;
        using var logs = TestLogManager.CreateInMemory();
        using var shutdown = new CancellationTokenSource();
        using var waits = new ManualResetEventSlim();
        var partition = new TopicPartition { Topic = "closed-by-its-writer", Partition = 0 };
        var pipeline = new WriteChannelPipeline(
            workerCount: 2, channelCapacity: 16, batchSize: 4,
            at =>
            {
                // Not before the writer waits, or it would not go on in the worker's call.
                waits.Wait(ct);
                return logs.GetOrCreateLog(at);
            },
            shutdown);
        var batch = TestRecordBatch.Create(1);
        batch[^1] ^= (byte)(refused ? 0xFF : 0);
        var request = WriteRequest.Create(partition, batch, 0, batch.Length, refused ? BatchCrcMode.Validate : BatchCrcMode.Recompute, ct);
        var closedAfter = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);

        // The worker may go on in this call, and waits then.
        var writing = Task.Run(() => pipeline.Writer.TryWrite(request), ct);
        // Off the test's context, where the writer would go on otherwise.
        await Task.Run(() => request.CompletionSource.ValueTask.GetAwaiter().UnsafeOnCompleted(() =>
        {
            var started = Stopwatch.GetTimestamp();
            pipeline.Dispose();
            closedAfter.SetResult(Stopwatch.GetElapsedTime(started));
        }), ct);
        waits.Set();

        Assert.True(await closedAfter.Task.WaitAsync(TimeSpan.FromMinutes(1), ct) < Bound);
        Assert.True(await writing);
        Assert.Equal(refused, request.CompletionSource.ValueTask.IsFaulted);
    }
}
