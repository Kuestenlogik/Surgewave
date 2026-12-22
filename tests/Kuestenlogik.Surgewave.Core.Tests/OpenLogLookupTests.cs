using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// Every append looks its partition's log up. An open log is found without an allocation: a closure for the logs that
/// are still to be created was allocated each time, which the benchmarks showed and no test did.
/// </summary>
public sealed class OpenLogLookupTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "surgewave-lookup-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _logs;

    public OpenLogLookupTests() => _logs = new LogManager(_dir, new MemoryLogSegmentFactory());

    public void Dispose()
    {
        _logs.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public void AnOpenLogIsFoundWithoutAnAllocation()
    {
        var tp = new TopicPartition { Topic = "orders", Partition = 0 };
        var open = _logs.GetOrCreateLog(tp);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var found = true;
        for (var i = 0; i < 1000; i++)
            found &= ReferenceEquals(open, _logs.GetOrCreateLog(tp));
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.True(found);
        Assert.True(allocated < 1000, $"1000 lookups allocated {allocated} bytes");
    }
}
