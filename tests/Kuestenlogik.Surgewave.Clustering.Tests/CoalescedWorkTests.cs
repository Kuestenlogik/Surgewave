using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The controller creates the coordinators' topics once enough brokers are unfenced, and is told of each one. Told
/// while it was at it, it dropped the call: it had counted two of three brokers for <c>__consumer_offsets</c>, the
/// third was unfenced before it came to <c>__transaction_state</c>, and the first topic was never created (#184).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class CoalescedWorkTests
{
    private readonly CoalescedWork _work = new();

    [Fact]
    public async Task AskedForWhileItRuns_ItRunsOnceMoreAndSeesTheChange()
    {
        var brokers = 2;
        List<int> seen = [];
        var looked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var goOn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var running = _work.RunAsync(async () =>
        {
            seen.Add(Volatile.Read(ref brokers));
            looked.TrySetResult();
            await goOn.Task;
        });
        await looked.Task;

        // The third broker is unfenced after the run has counted; two calls say so and neither waits for the run.
        Volatile.Write(ref brokers, 3);
        Assert.True(_work.RunAsync(NotThisOne).IsCompletedSuccessfully);
        Assert.True(_work.RunAsync(NotThisOne).IsCompletedSuccessfully);
        goOn.SetResult();
        await running;

        Assert.Equal([2, 3], seen);
    }

    [Fact]
    public async Task AskedForAfterItEnded_ItRunsAgain()
    {
        var runs = 0;
        for (var i = 0; i < 3; i++)
        {
            await _work.RunAsync(() =>
            {
                runs++;
                return Task.CompletedTask;
            });
        }

        Assert.Equal(3, runs);
    }

    [Fact]
    public async Task ARunThatFails_DoesNotKeepTheNextOneAway()
    {
        await Assert.ThrowsAsync<InvalidOperationException>(() => _work.RunAsync(() => throw new InvalidOperationException()));

        var ran = false;
        await _work.RunAsync(() =>
        {
            ran = true;
            return Task.CompletedTask;
        });

        Assert.True(ran);
    }

    private static Task NotThisOne() => throw new InvalidOperationException("The run under way goes round again; no second one is started.");
}
