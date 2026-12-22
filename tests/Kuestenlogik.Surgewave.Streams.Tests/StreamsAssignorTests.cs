using Kuestenlogik.Surgewave.Streams.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.Streams.Tests;

public sealed class StreamsAssignorTests
{
    private static readonly Dictionary<string, int> Topics = new() { ["orders"] = 6, ["customers"] = 6, ["rates"] = 2 };

    [Fact]
    public void PartitionsOfOneNumberStayTogether()
    {
        var assignment = Assign(new StreamsAssignor(), "a", "b", "c", "d");

        foreach (var partitions in assignment.Values)
        {
            Assert.Equal(
                partitions.Where(p => p.Topic == "orders").Select(p => p.Partition),
                partitions.Where(p => p.Topic == "customers").Select(p => p.Partition));
        }
        Assert.Equal(14, assignment.Values.Sum(p => p.Distinct().Count()));
        Assert.Equal([1, 1, 2, 2], assignment.Values.Select(Tasks).Select(t => t.Count).Order());
    }

    [Fact]
    public void AnInstanceThatComesTakesOnlyItsShare_AndOneThatGoesMovesOnlyWhatItHad()
    {
        var assignor = new StreamsAssignor();
        var alone = Assign(assignor, "b");
        var two = Assign(assignor, "a", "b");
        var three = Assign(assignor, "a", "b", "c");
        var twoAgain = Assign(assignor, "b", "c");

        Assert.Equal(6, Tasks(alone["b"]).Count);
        Assert.Equal(3, Tasks(two["b"]).Count);
        Assert.Subset(Tasks(two["a"]), Tasks(three["a"]));
        Assert.Subset(Tasks(two["b"]), Tasks(three["b"]));
        Assert.Equal(2, Tasks(three["c"]).Count);
        Assert.Superset(Tasks(three["b"]), Tasks(twoAgain["b"]));
        Assert.Superset(Tasks(three["c"]), Tasks(twoAgain["c"]));
    }

    [Fact]
    public void MoreInstancesThanPartitions_SomeHaveNone()
        => Assert.Equal([0, 1, 1], new StreamsAssignor()
            .Assign([("a", ["t"]), ("b", ["t"]), ("c", ["t"])], new Dictionary<string, int> { ["t"] = 2 })
            .Values.Select(p => p.Count).Order());

    private static HashSet<int> Tasks(List<(string Topic, int Partition)> partitions) => [.. partitions.Select(p => p.Partition)];

    private static Dictionary<string, List<(string Topic, int Partition)>> Assign(StreamsAssignor assignor, params string[] members)
        => assignor.Assign([.. members.Select(m => (m, (IReadOnlyCollection<string>)Topics.Keys))], Topics);
}
