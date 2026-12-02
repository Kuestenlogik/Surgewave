using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing.Chaos.Quorum;
using Xunit;

namespace Kuestenlogik.Surgewave.Testing.Chaos.Tests.Quorum;

/// <summary>
/// <see cref="RaftSafetyChecker"/> finds each broken guarantee in a record made up for it, and none in a sound one.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftSafetyCheckerTests
{
    [Fact]
    public void ASoundRecordHasNoViolation()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordLeaderClaim(1, 1);
        seen.RecordLeaderClaim(1, 1);
        seen.RecordLeaderClaim(2, 2);
        foreach (var node in new[] { 1, 2, 3 })
        {
            seen.RecordApplied(Entry(node, 2, 1, [7]));
            seen.RecordApplied(Voters(node, 3, 2, 1, 2, 3, 4));
            seen.RecordApplied(Voters(node, 5, 2, 2, 3, 4));
        }
        seen.RecordApplied(Entry(1, 2, 1, [7], incarnation: 2)); // node 1 again, from the beginning
        seen.RecordAcknowledged(new AcknowledgedProposal(2, [7]));
        seen.RecordVoterChange(new AcknowledgedVoterChange(VoterChangeKind.Add, 4));
        seen.RecordVoterChange(new AcknowledgedVoterChange(VoterChangeKind.Remove, 1));

        var result = new RaftSafetyChecker().Check(seen);

        Assert.True(result.IsValid, result.Describe());
    }

    [Fact]
    public void TwoLeadersOfOneTermAreFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordLeaderClaim(4, 1);
        seen.RecordLeaderClaim(4, 3);

        var violation = Assert.IsType<TwoLeadersInOneTermViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));

        Assert.Equal((4, 1, 3), (violation.Term, violation.LeaderA, violation.LeaderB));
    }

    [Fact]
    public void TwoEntriesAtOneIndexAreFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Entry(1, 2, 1, [7]));
        seen.RecordApplied(Entry(2, 2, 2, [8]));

        var violation = Assert.IsType<DivergentEntryViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));

        Assert.Equal(2, violation.Index);
    }

    [Fact]
    public void AnEntryAppliedBeforeAnEarlierOneIsFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Entry(1, 3, 1, [7]));
        seen.RecordApplied(Entry(1, 2, 1, [8]));

        Assert.IsType<AppliedOutOfOrderViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));
    }

    [Fact]
    public void AnAcknowledgedProposalThatIsNotAtItsIndexIsFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Entry(1, 2, 1, [8]));
        seen.RecordAcknowledged(new AcknowledgedProposal(2, [7])); // another entry stands there
        seen.RecordAcknowledged(new AcknowledgedProposal(9, [9])); // nothing does

        var violations = new RaftSafetyChecker().Check(seen).Violations;

        Assert.Equal(2, violations.Count);
        Assert.All(violations, v => Assert.IsType<AcknowledgedEntryLostViolation>(v));
    }

    [Fact]
    public void AProposalAppliedAtTwoIndexesIsFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Entry(1, 2, 1, [7]));
        seen.RecordApplied(Entry(1, 3, 1, [7]));
        seen.RecordAcknowledged(new AcknowledgedProposal(2, [7]));

        var violation = Assert.IsType<AppliedTwiceViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));

        Assert.Equal((2, 3), (violation.FirstIndex, violation.SecondIndex));
    }

    [Fact]
    public void AVoterSetThatChangesTwoVotersIsFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Voters(1, 2, 1, 1, 2, 4)); // 3 out and 4 in at once

        var violation = Assert.IsType<VoterSetJumpViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));

        Assert.Equal([1, 2, 4], violation.After);
    }

    [Fact]
    public void AnAcknowledgedChangeOfTheVotersThatTheLogDoesNotHoldIsFound()
    {
        var seen = new RaftObservations([1, 2, 3]);
        seen.RecordApplied(Voters(1, 2, 1, 1, 2, 3, 4));
        seen.RecordVoterChange(new AcknowledgedVoterChange(VoterChangeKind.Add, 4));
        seen.RecordVoterChange(new AcknowledgedVoterChange(VoterChangeKind.Remove, 2));

        var violation = Assert.IsType<VoterChangeLostViolation>(Assert.Single(new RaftSafetyChecker().Check(seen).Violations));

        Assert.Equal((VoterChangeKind.Remove, 2, 1, 0), (violation.Kind, violation.NodeId, violation.Acknowledged, violation.Committed));
    }

    private static AppliedEntry Entry(int node, long index, int term, byte[] data, int incarnation = 1) =>
        new(node, incarnation, index, term, MetadataCommandType.ConfigChanged, data);

    private static AppliedEntry Voters(int node, long index, int term, params int[] voters) =>
        new(node, 1, index, term, MetadataCommandType.VoterChange, VoterSetEntry.Encode(new RaftConfiguration
        {
            ConfigurationSequence = index,
            Voters = [.. voters.Select(id => new RaftVoter { NodeId = id, DirectoryId = Guid.Empty, Listeners = [] })],
        }));
}
