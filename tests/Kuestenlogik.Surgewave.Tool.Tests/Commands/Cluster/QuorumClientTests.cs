using Kuestenlogik.Surgewave.Cli.Commands.Cluster;
using Xunit;

namespace Kuestenlogik.Surgewave.Tool.Tests.Commands.Cluster;

/// <summary>
/// The CLI reads the quorum and the answer to a change of its voters from the broker's REST interface (#343): the
/// JSON of a proto message, which leaves out a field that has its default and writes a 64-bit number as a string.
/// </summary>
public sealed class QuorumClientTests
{
    [Fact]
    public void TheQuorumIsReadFromTheJsonOfTheAnswer()
    {
        const string json = """
            {
              "status": {},
              "leaderId": 2,
              "leaderEpoch": 7,
              "highWatermark": "41",
              "voters": [
                { "nodeId": 2, "directoryId": "00000000-0000-0000-0000-000000000000", "logEndOffset": "41",
                  "lastFetchTimestamp": "-1", "lastCaughtUpTimestamp": "1700000000000" },
                { "nodeId": 4, "directoryId": "0f8fad5b-d9cb-469f-a165-70867728950e", "logEndOffset": "40",
                  "lastFetchTimestamp": "1700000000100", "lastCaughtUpTimestamp": "1700000000050",
                  "listeners": [ { "name": "REPLICATION", "host": "node-4", "port": 9004 } ] },
                { "directoryId": "00000000-0000-0000-0000-000000000000", "logEndOffset": "-1",
                  "lastFetchTimestamp": "-1", "lastCaughtUpTimestamp": "-1" }
              ],
              "observers": [ { "nodeId": 5, "logEndOffset": "39" } ]
            }
            """;

        var quorum = QuorumClient.ParseQuorum(json);

        Assert.Null(quorum.Error);
        Assert.Equal((2, 7, 41L), (quorum.LeaderId, quorum.LeaderEpoch, quorum.HighWatermark));
        Assert.Equal([2, 4, 0], quorum.Voters.Select(v => v.NodeId)); // node 0's id has its default and is left out
        Assert.Equal(41, quorum.Voters[0].LogEndOffset);
        Assert.Equal(1700000000050, quorum.Voters[1].LastCaughtUpTimestamp);
        Assert.Equal("0f8fad5b-d9cb-469f-a165-70867728950e", quorum.Voters[1].DirectoryId);
        Assert.Equal(["REPLICATION://node-4:9004"], quorum.Voters[1].Listeners);
        Assert.Equal(-1, quorum.Voters[2].LogEndOffset);
        var observer = Assert.Single(quorum.Observers);
        Assert.Equal((5, 39L, 0L), (observer.NodeId, observer.LogEndOffset, observer.LastFetchTimestamp));
    }

    [Fact]
    public void AQuorumThatNoLeaderDescribedSaysWhy()
    {
        var quorum = QuorumClient.ParseQuorum(
            """{ "status": { "errorCode": "NOT_LEADER_FOR_PARTITION", "errorMessage": "No leader of the metadata log answered." }, "leaderId": -1 }""");

        Assert.Equal("No leader of the metadata log answered.", quorum.Error);
        Assert.Empty(quorum.Voters);
    }

    [Fact]
    public void AChangeThatWasMadeHasNoError()
    {
        // The status of a change that was made is an empty object, or is left out with its fields.
        foreach (var json in new[]
        {
            """{ "status": {}, "leaderId": 2, "leaderEpoch": 7 }""",
            """{ "status": { "errorCode": "NONE" }, "leaderId": 2, "leaderEpoch": 7 }""",
            """{ "leaderId": 2, "leaderEpoch": 7 }""",
        })
        {
            var change = QuorumClient.ParseChange(json);

            Assert.True(change.IsDone, json);
            Assert.Equal((2, 7), (change.LeaderId, change.LeaderEpoch));
        }
    }

    [Fact]
    public void AChangeThatWasNotMadeCarriesItsReason()
    {
        var change = QuorumClient.ParseChange(
            """{ "status": { "errorCode": "DUPLICATE_VOTER", "errorMessage": "Node 4 is a voter already." }, "leaderId": 2, "leaderEpoch": 7 }""");

        Assert.False(change.IsDone);
        Assert.Equal("DUPLICATE_VOTER", change.ErrorCode);
        Assert.Equal("Node 4 is a voter already.", change.ErrorMessage);
    }
}
