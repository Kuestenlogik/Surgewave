using System.Text.Json;
using Kuestenlogik.Surgewave.Clustering;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>
/// An embedded broker that is its whole quorum is handed to its host caught up with its metadata log (#250): what
/// the log held before the restart is there on the line after <c>StartAsync</c>.
/// </summary>
/// <remarks>
/// The broker applies its log only once its Raft node is elected, an election timeout after the start. The timeout
/// here is seconds, so a start that does not wait for it returns long before: the topic is not there, every time.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class MetadataCatchUpOnStartTests
{
    // The metadata log's commands are camel-cased JSON.
    private static readonly JsonSerializerOptions CommandJson = new(JsonSerializerDefaults.Web);

    [Fact]
    public async Task TheBrokersOfAClusterStartedTogetherAreHandedBackReady()
    {
        // Started one after the other, a broker of three was handed back before the cluster had a controller, and
        // the caller found out for itself when it could be used (#264).
        var ct = TestContext.Current.CancellationToken;
        var root = Path.Combine(Path.GetTempPath(), "surgewave-runtime-cluster-" + Guid.NewGuid().ToString("N"));
        var ports = ReservePorts(6);
        var quorum = string.Join(",", Enumerable.Range(0, 3).Select(i => $"{i + 1}@127.0.0.1:{ports[3 + i]}"));
        var nodes = Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i]}:{ports[3 + i]}").ToArray();
        var options = Enumerable.Range(0, 3).Select(i => SurgewaveRuntime.CreateBuilder()
            .WithBrokerId(i + 1)
            .WithHost("127.0.0.1")
            .WithPort(ports[i])
            .WithReplicationPort(ports[3 + i])
            .WithCluster([.. nodes.Where((_, n) => n != i)])
            .WithControllerQuorum(quorum)
            .WithDataDirectory(Path.Combine(root, (i + 1).ToString(System.Globalization.CultureInfo.InvariantCulture)))
            .WithStorageEngine(StorageEngines.Memory)
            .WithShutdownTimeout(2)
            .Build()).ToList();

        var brokers = await SurgewaveRuntime.StartClusterAsync(options, ct);
        try
        {
            // On the line after the start: one controller, known to all, and every broker registered on every broker.
            Assert.Equal(3, brokers.Count);
            Assert.Single(brokers, b => b.IsController);
            var controller = brokers.Single(b => b.IsController).BrokerId;
            foreach (var broker in brokers)
            {
                Assert.True(broker.WaitForMetadataCaughtUpAsync(ct).IsCompletedSuccessfully);
                Assert.Equal(controller, broker.ClusterState!.ControllerId);
                Assert.NotNull(broker.ClusterState.GetBroker(broker.BrokerId));
            }
        }
        finally
        {
            foreach (var broker in brokers)
                await broker.DisposeAsync();
            try { if (Directory.Exists(root)) Directory.Delete(root, recursive: true); }
            catch (IOException) { /* a file still held is not a failure */ }
        }
    }

    [Fact]
    public async Task AClusterOfWhichOneBrokerDoesNotStartLeavesNothingRunning()
    {
        var ct = TestContext.Current.CancellationToken;
        var root = Path.Combine(Path.GetTempPath(), "surgewave-runtime-cluster-" + Guid.NewGuid().ToString("N"));
        var ports = ReservePorts(4);
        var quorum = $"1@127.0.0.1:{ports[2]},2@127.0.0.1:{ports[3]}";

        // The second broker is given the first one's client port, which is taken by then.
        var options = Enumerable.Range(0, 2).Select(i => SurgewaveRuntime.CreateBuilder()
            .WithBrokerId(i + 1)
            .WithHost("127.0.0.1")
            .WithPort(ports[0])
            .WithReplicationPort(ports[2 + i])
            .WithCluster()
            .WithControllerQuorum(quorum)
            .WithDataDirectory(Path.Combine(root, (i + 1).ToString(System.Globalization.CultureInfo.InvariantCulture)))
            .WithStorageEngine(StorageEngines.Memory)
            .WithShutdownTimeout(2)
            .Build()).ToList();

        try
        {
            await Assert.ThrowsAnyAsync<Exception>(() => SurgewaveRuntime.StartClusterAsync(options, ct));

            // The first broker was stopped with the failure: its port is free again.
            using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, ports[0]);
            listener.Start();
        }
        finally
        {
            try { if (Directory.Exists(root)) Directory.Delete(root, recursive: true); }
            catch (IOException) { /* a file still held is not a failure */ }
        }
    }

    private static int[] ReservePorts(int count)
    {
        var listeners = new List<System.Net.Sockets.TcpListener>(count);
        try
        {
            for (var i = 0; i < count; i++)
            {
                var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
                listener.Start();
                listeners.Add(listener);
            }

            return [.. listeners.Select(l => ((System.Net.IPEndPoint)l.LocalEndpoint).Port)];
        }
        finally
        {
            foreach (var listener in listeners)
                listener.Stop();
        }
    }

    [Fact]
    public async Task ABrokerThatIsItsWholeQuorumIsStartedOnceItHasAppliedTheLogItFound()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDirectory = Path.Combine(Path.GetTempPath(), "surgewave-runtime-catch-up-" + Guid.NewGuid().ToString("N"));
        try
        {
            // What an earlier run left in the broker's metadata log: a topic.
            var raft = new ClusteringConfig { BrokerId = 0, RaftDataDirectory = Path.Combine(dataDirectory, "raft") };
            await new RaftPersistence(NullLogger<RaftPersistence>.Instance, raft).AppendEntriesAsync(
            [
                new RaftLogEntry { Term = 1, Index = 1, CommandType = MetadataCommandType.Noop, Data = [] },
                new RaftLogEntry
                {
                    Term = 1,
                    Index = 2,
                    CommandType = MetadataCommandType.TopicCreated,
                    Data = JsonSerializer.SerializeToUtf8Bytes(
                        new TopicCreatedCommand("payments", Guid.NewGuid(), 1, 1, [], [new PartitionAssignment(0, [0], 1)]),
                        CommandJson),
                },
            ]);

            await using var broker = await SurgewaveRuntime.CreateBuilder()
                .WithBrokerId(0)
                .WithCluster()
                .WithDataDirectory(dataDirectory)
                .WithStorageEngine(StorageEngines.Memory)
                .WithRaftElectionTimeout(1000, 1001)
                .WithShutdownTimeout(2)
                .Build()
                .StartAsync(ct);

            Assert.NotNull(broker.ClusterState!.GetTopic("payments"));
            Assert.True(broker.IsController);
            Assert.True(broker.WaitForMetadataCaughtUpAsync(ct).IsCompletedSuccessfully);
        }
        finally
        {
            try { if (Directory.Exists(dataDirectory)) Directory.Delete(dataDirectory, recursive: true); }
            catch (IOException) { /* a file still held is not a failure */ }
        }
    }
}
