using System.Buffers.Binary;
using System.Text;
using Kuestenlogik.Surgewave.Broker.Native.Assignors;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>What the sticky and the rack-aware assignors promise, over groups made at random (#132).</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class BalancedStickyAssignmentTests
{
    private static readonly string[] Racks = ["a", "b", "c"];

    [Fact]
    public void AMemberJoins_OnlyItsShareMoves()
    {
        var before = Assign(new StickyAssignor(), 12, [Member("m1"), Member("m2")]);
        var after = Assign(new StickyAssignor(), 12, [Member("m1", before["m1"]), Member("m2", before["m2"]), Member("m3")]);

        Assert.All(after.Values, p => Assert.Equal(4, p.Count));
        Assert.Subset(before["m1"].ToHashSet(), after["m1"].ToHashSet());
        Assert.Subset(before["m2"].ToHashSet(), after["m2"].ToHashSet());
    }

    [Fact]
    public void SameSubscriptions_BalancedWithTheMostPartitionsInTheirLeadersRack_AndStable()
    {
        var random = new Random(132);
        for (var round = 0; round < 2_000; round++)
        {
            var partitions = random.Next(0, 25);
            var led = Enumerable.Range(0, partitions).Select(_ => random.Next(4) is var r && r < 3 ? Racks[r] : null).ToArray();
            var members = Enumerable.Range(0, random.Next(1, 8))
                .Select(i => Member($"m{i}", [], random.Next(5) is var r && r < 3 ? Racks[r] : null)).ToList();
            // Any previous assignment, balanced or not.
            var previous = Enumerable.Range(0, partitions).GroupBy(_ => random.Next(members.Count + 1))
                .ToDictionary(g => $"m{g.Key}", g => g.Select(p => new AssignedPartition("t", p)).ToList());
            members = [.. members.Select(m => Member(m.MemberId, previous.GetValueOrDefault(m.MemberId, []), m.Rack))];

            var result = Assign(new RackAwareAssignor(), partitions, members, p => [led[p.Partition]]);

            Assert.Equal(partitions, result.Values.SelectMany(p => p).Distinct().Count());
            Assert.Equal(partitions, result.Values.Sum(p => p.Count));
            Assert.True(result.Values.Max(p => p.Count) - result.Values.Min(p => p.Count) <= 1);
            Assert.Equal(MostLocal(led, members), Local(result, members, led));

            var again = Assign(
                new RackAwareAssignor(), partitions, [.. members.Select(m => Member(m.MemberId, result[m.MemberId], m.Rack))], p => [led[p.Partition]]);
            Assert.All(result, r => Assert.Equal(r.Value, again[r.Key]));

            // Without racks, no assignment as balanced keeps more.
            var (share, larger) = Math.DivRem(partitions, members.Count);
            var had = members.Select(m => previous.GetValueOrDefault(m.MemberId, []).Count).ToList();
            var sticky = Assign(new StickyAssignor(), partitions, members);
            Assert.Equal(
                had.Sum(h => Math.Min(h, share)) + Math.Min(larger, had.Count(h => h > share)),
                sticky.Sum(s => s.Value.Intersect(previous.GetValueOrDefault(s.Key, [])).Count()));
        }
    }

    [Fact]
    public void ALargerShareIsNotKept_WhereAnotherRackNeedsIt()
    {
        // Two members in rack a for its three partitions, one in rack c for its four; one member can have three.
        string[] led = ["a", "a", "a", "c", "c", "c", "c"];
        List<AssignedPartition> all = [new("t", 0), new("t", 1), new("t", 2)];
        List<MemberSubscription> members = [Member("m1", all, "a"), Member("m2", [], "a"), Member("m3", [], "c")];

        var result = Assign(new RackAwareAssignor(), 7, members, p => [led[p.Partition]]);

        Assert.Equal(3, result["m3"].Count);
        Assert.Equal(6, Local(result, members, led));
    }

    [Fact]
    public void APartitionThatMoves_PrefersAReplicasRack()
    {
        // Nobody is in the leader's rack; partition 1 has a replica in rack b.
        var result = Assign(
            new RackAwareAssignor(), 2, [Member("m1", [], "b"), Member("m2", [], "c")], p => ["a", p.Partition == 1 ? "b" : "c"]);

        Assert.Equal([new AssignedPartition("t", 1)], result["m1"]);
        Assert.Equal([new AssignedPartition("t", 0)], result["m2"]);
    }

    [Fact]
    public void DifferentSubscriptions_AreEvenedOut()
    {
        var topics = new Dictionary<string, int> { ["both"] = 6, ["one"] = 3 };
        List<MemberSubscription> members =
        [
            new("m1", ["both", "one"], UserData([.. Enumerable.Range(0, 6).Select(p => new AssignedPartition("both", p))])),
            new("m2", ["both"], []),
        ];

        var result = new StickyAssignor().Assign([.. topics.Keys], topics, members);

        Assert.Equal(9, result.Values.Sum(p => p.Count));
        Assert.Equal(3, result["m1"].Count(p => p.Topic == "one"));
        Assert.InRange(result["m2"].Count, 4, 5);
        Assert.All(result["m2"], p => Assert.Equal("both", p.Topic));
    }

    [Theory]
    [InlineData(new byte[] { 0 })]
    [InlineData(new byte[] { 0, 1, 0, 50, 1, 2 })]
    [InlineData(new byte[] { 0, 1, 255, 255, 0, 0 })]
    [InlineData(new byte[] { 0, 1, 0, 1, 65 })]
    public void UserDataThatIsNotOurs_IsNoPreviousAssignment(byte[] userData)
    {
        var result = Assign(new StickyAssignor(), 2, [new("m1", ["t"], userData), Member("m2")]);

        Assert.All(result.Values, p => Assert.Single(p));
    }

    // Every rack can hold its members' shares, and as many larger ones as there are to give.
    private static int MostLocal(string?[] led, List<MemberSubscription> members)
    {
        var (share, larger) = Math.DivRem(led.Length, members.Count);
        var local = 0;
        var needed = 0;
        foreach (var rack in Racks)
        {
            var leaders = led.Count(r => r == rack);
            var inRack = members.Count(m => m.Rack == rack);
            local += Math.Min(leaders, share * inRack);
            needed += Math.Clamp(leaders - (share * inRack), 0, inRack);
        }

        return local + Math.Min(larger, needed);
    }

    private static int Local(Dictionary<string, List<AssignedPartition>> result, List<MemberSubscription> members, string?[] led)
        => members.Sum(m => result[m.MemberId].Count(p => m.Rack is not null && led[p.Partition] == m.Rack));

    private static Dictionary<string, List<AssignedPartition>> Assign(IPartitionAssignor assignor, int partitions, List<MemberSubscription> members)
        => assignor.Assign(["t"], new() { ["t"] = partitions }, members);

    private static Dictionary<string, List<AssignedPartition>> Assign(
        RackAwareAssignor assignor, int partitions, List<MemberSubscription> members, Func<AssignedPartition, IReadOnlyList<string?>> racksOf)
        => assignor.Assign(["t"], new() { ["t"] = partitions }, members, racksOf);

    private static MemberSubscription Member(string id, List<AssignedPartition>? previous = null, string? rack = null)
        => new(id, ["t"], UserData(previous ?? []), rack);

    private static byte[] UserData(List<AssignedPartition> partitions)
    {
        using var stream = new MemoryStream();
        Span<byte> buffer = stackalloc byte[4];
        var topics = partitions.GroupBy(p => p.Topic).ToList();
        BinaryPrimitives.WriteInt16BigEndian(buffer, (short)topics.Count);
        stream.Write(buffer[..2]);
        foreach (var topic in topics)
        {
            var name = Encoding.UTF8.GetBytes(topic.Key);
            BinaryPrimitives.WriteInt16BigEndian(buffer, (short)name.Length);
            stream.Write(buffer[..2]);
            stream.Write(name);
            BinaryPrimitives.WriteInt32BigEndian(buffer, topic.Count());
            stream.Write(buffer);
            foreach (var partition in topic)
            {
                BinaryPrimitives.WriteInt32BigEndian(buffer, partition.Partition);
                stream.Write(buffer);
            }
        }

        return stream.ToArray();
    }
}
