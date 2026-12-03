using Kuestenlogik.Surgewave.Clustering.Raft;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A voter holds its own entry of the voter set against the directory and the replication endpoint it runs with
/// (#347), and names the update that makes the entry true.
/// </summary>
public sealed class OwnVoterEntryTests
{
    private static readonly Guid Own = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e");
    private static readonly Guid Other = Guid.Parse("7c9e6679-7425-40de-944b-e07fc1f90ae7");

    [Fact]
    public void ANodeTheVoterSetDoesNotNameHasNothingToHold()
    {
        Assert.Equal(OwnVoterEntryState.None, OwnVoterEntry.Hold(null, 2, Own, "node-2", 9002).State);
        Assert.Equal(OwnVoterEntryState.None, OwnVoterEntry.Hold(Voters(Voter(1, Own)), 2, Own, "node-2", 9002).State);
    }

    [Fact]
    public void AnEntryThatNamesTheDirectoryAndTheEndpointIsCurrent()
    {
        var (state, update) = OwnVoterEntry.Hold(Voters(Voter(2, Own, Replication("node-2", 9002))), 2, Own, "node-2", 9002);

        Assert.Equal(OwnVoterEntryState.Current, state);
        Assert.Null(update);
    }

    [Fact]
    public void AVoterThatMovedNamesItsNewEndpointAndKeepsTheOtherListeners()
    {
        var controller = new RaftListener { Name = "CONTROLLER", Host = "node-2", Port = 9093 };
        var (state, update) = OwnVoterEntry.Hold(
            Voters(Voter(2, Own, controller, Replication("node-2", 9002))), 2, Own, "node-2b", 9012);

        Assert.Equal(OwnVoterEntryState.Stale, state);
        Assert.NotNull(update);
        Assert.Equal((VoterChangeKind.Update, 2, Own), (update.Kind, update.NodeId, update.DirectoryId));
        Assert.Equal([Replication("node-2b", 9012), controller], update.Listeners);
    }

    [Fact]
    public void AVoterOfTheConfigurationGetsItsDirectoryAndEndpoint()
    {
        // The first change writes the voters of the configuration into the log as they were: without either.
        var (state, update) = OwnVoterEntry.Hold(Voters(Voter(2, Guid.Empty)), 2, Own, "node-2", 9002);

        Assert.Equal(OwnVoterEntryState.Stale, state);
        Assert.Equal(Own, update!.DirectoryId);
        Assert.Equal([Replication("node-2", 9002)], update.Listeners);
    }

    [Fact]
    public void ANodeUnderAnotherDirectoryThanItsEntrySaysNothing()
    {
        // The directory tells the voter from another node that starts under its id.
        var (state, update) = OwnVoterEntry.Hold(Voters(Voter(2, Other, Replication("node-2", 9002))), 2, Own, "node-2b", 9012);

        Assert.Equal(OwnVoterEntryState.OtherDirectory, state);
        Assert.Null(update);
    }

    [Fact]
    public void ANodeWithoutADirectoryKeepsTheOneOfItsEntry()
    {
        var (state, update) = OwnVoterEntry.Hold(Voters(Voter(2, Other, Replication("node-2", 9002))), 2, Guid.Empty, "node-2b", 9012);

        Assert.Equal(OwnVoterEntryState.Stale, state);
        Assert.Equal(Other, update!.DirectoryId);
    }

    private static RaftListener Replication(string host, ushort port) => new() { Name = "REPLICATION", Host = host, Port = port };

    private static RaftVoter Voter(int id, Guid directory, params RaftListener[] listeners) =>
        new() { NodeId = id, DirectoryId = directory, Listeners = [.. listeners] };

    private static RaftConfiguration Voters(params RaftVoter[] voters) => new() { Voters = [.. voters], ConfigurationSequence = 1 };
}
