using DotNet.Testcontainers.Containers;
using Kuestenlogik.Surgewave.Coordination.Coordinators;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// The coordinator slices across three brokers with a Java 4.x client — Apache Kafka's own tools (#220): one group
/// coordinator for consumers bootstrapped at different brokers (#204), offsets that outlive their coordinator (#205),
/// and a transaction across partitions led by different brokers (#197). The .NET client shows the same in
/// <c>GroupCoordinatorClusterTests</c> and <c>TransactionCoordinatorClusterTests</c>. A test that stops a broker is in
/// <see cref="JavaClientClusterFailoverTests"/>, with a cluster of its own.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class JavaClientClusterTests(JavaClusterFixture fixture, ITestOutputHelper output) : IClassFixture<JavaClusterFixture>
{
    private const int Records = 300;

    [Fact(Timeout = 240_000)]
    public async Task TwoConsumersBootstrappedAtDifferentBrokersShareOneGroup()
    {
        var cluster = fixture.ClusterOrSkip();
        var (topic, group) = Names("share");
        var running = cluster.Running.ToList();
        var (first, second) = (running[0], running[1]);
        await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --partitions 3 --replication-factor 3", first);

        // Both hold partitions before anything is produced, so neither takes every record before the other has its
        // share. Being members is not enough: the first to join holds every partition until it rejoins, a heartbeat
        // interval after the second one joined, and takes every record produced until then. And both read from the
        // beginning: a record produced before a consumer has found the end of its partition is not lost to it. The
        // tool ends after its timeout without a record, which starts with the consumer: until the first one it has
        // to last over the looks at the group below, each a Java start of its own, and the producer's.
        var consumers = new[] { first, second }.Select(b => fixture.RunAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {topic} --group {group} --from-beginning --timeout-ms 45000",
            b, TestContext.Current.CancellationToken)).ToArray();
        Assert.True(await ClientDrive.UntilAsync(
                async () => (await MemberPartitionsAsync(group, first)) is { Count: 2 } held && held.All(partitions => partitions > 0),
                TimeSpan.FromSeconds(90)),
            "the two consumers did not share the partitions in one group");

        // Keyed, so the records spread over the partitions: without keys the producer puts them all into one.
        await RunOkAsync(
            $"seq 1 {Records} | sed 's/.*/&:&/' | kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic {topic} " +
            "--property parse.key=true --property key.separator=:", second);
        var consumed = (await Task.WhenAll(consumers)).Select(r => Lines(r.Stdout)).ToArray();

        output.WriteLine($"consumed {consumed[0]} and {consumed[1]}");
        Assert.All(consumed, c => Assert.True(c > 0, "a consumer of the group got no partition"));
        Assert.Equal(Records, consumed.Sum());
    }

    [Fact(Timeout = 240_000)]
    public async Task ATransactionAcrossPartitionsLedByDifferentBrokersCommits()
    {
        var cluster = fixture.ClusterOrSkip();
        var (topic, group) = Names("txn");
        var transactionalId = $"{topic}-tx";
        var bootstrap = cluster.Running.First();
        await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --partitions 3 --replication-factor 3", bootstrap);
        Assert.True(await bootstrap.WaitForAsync(
            () => Enumerable.Range(0, 3).All(p => CoordinatorCluster.LeaderOf(bootstrap, topic, p) > 0), TimeSpan.FromSeconds(30)));
        var leaders = Enumerable.Range(0, 3).Select(p => CoordinatorCluster.LeaderOf(bootstrap, topic, p)!.Value).Distinct().ToList();
        output.WriteLine($"{transactionalId} is coordinated by broker {cluster.CoordinatorOf(CoordinatorKind.Transaction, transactionalId).BrokerId}; {topic} is led by {string.Join(",", leaders)}");
        Assert.True(leaders.Count > 1, "the topic's partitions are all led by one broker");

        await RunOkAsync(
            $"kafka-producer-perf-test.sh --topic {topic} --num-records {Records} --record-size 100 --throughput -1 " +
            $"--transaction-duration-ms 200 --producer-props bootstrap.servers=$BOOTSTRAP transactional.id={transactionalId}",
            bootstrap);
        var consumed = await fixture.RunAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {topic} --group {group} --from-beginning " +
            $"--max-messages {Records} --timeout-ms 60000 --isolation-level read_committed",
            cluster.Running.Last(), TestContext.Current.CancellationToken);

        Assert.Equal(Records, Lines(consumed.Stdout));
        var transactions = await RunOkAsync("kafka-transactions.sh --bootstrap-server $BOOTSTRAP list", bootstrap);
        // TransactionalId, Coordinator, ProducerId, TransactionState
        var row = Assert.Single(Columns(transactions.Stdout), c => c[0] == transactionalId);
        Assert.Equal("CompleteCommit", row[3]);
    }

    // #202 — kafka-topics' own placement: the topic has the replicas as asked, in their order, the first the leader. The
    // assignment used to be dropped, and the topic got the controller's placement without an error.
    [Fact(Timeout = 240_000)]
    public async Task KafkaTopicsCreatesATopicWithTheReplicaAssignmentAsked()
    {
        var cluster = fixture.ClusterOrSkip();
        var (topic, _) = Names("assigned");
        var bootstrap = cluster.Running.First();
        await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --replica-assignment 3:1,1:3", bootstrap);

        // The tool describes through whichever broker it likes, so every broker has to know the placement first; each
        // look follows the signal of the next change, so none is missed.
        foreach (var clusterState in cluster.Running.Select(b => b.ClusterState!))
        {
            while (true)
            {
                var changed = clusterState.TopicsChanged;
                if (clusterState.GetTopic(topic) is { } known && Enumerable.Range(0, known.PartitionCount).All(p =>
                        clusterState.ReplicasOf(new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = p }).Count > 0))
                    break;
                await changed.WaitAsync(TestContext.Current.CancellationToken);
            }
        }

        // kafka-topics --describe asks for the topic's configs and its partition reassignments too, any broker it likes
        // (#240), then prints one row per partition: Topic: <t>  Partition: 0  Leader: 3  Replicas: 3,1  Isr: ...
        var described = await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --describe --topic {topic}", bootstrap);
        output.WriteLine(described.Stdout);
        var partitions = Columns(described.Stdout)
            .Where(c => c.Contains("Partition:"))
            .Select(c => (Partition: After(c, "Partition:"), Leader: After(c, "Leader:"), Replicas: After(c, "Replicas:")))
            .OrderBy(p => p.Partition, StringComparer.Ordinal)
            .ToList();
        Assert.Equal([("0", "3", "3,1"), ("1", "1", "1,3")], partitions);
    }

    // #340 — Kafka's own tool describes the quorum of the metadata log, asked at a broker that does not lead it: only
    // the leader knows how far the others are, so the broker asks it. The request was not advertised, and the tool
    // did not send it.
    [Fact(Timeout = 240_000)]
    public async Task KafkaMetadataQuorumDescribesTheQuorumAskedAtAFollower()
    {
        var cluster = fixture.ClusterOrSkip();
        var follower = cluster.Running.First(b => !b.IsController);
        var leader = cluster.Running.Single(b => b.IsController).BrokerId;
        var voters = cluster.Running.Select(b => b.BrokerId).Order().ToList();

        // The follower asks the controller it knows; the signal is taken before each look.
        while (true)
        {
            var changed = follower.ClusterState!.MembershipChanged;
            if (follower.ClusterState.ControllerId == leader)
                break;
            await changed.WaitAsync(TestContext.Current.CancellationToken);
        }

        var status = await RunOkAsync("kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP describe --status", follower);
        output.WriteLine(status.Stdout);
        var fields = status.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(line => line.Split(':', 2, StringSplitOptions.TrimEntries))
            .Where(parts => parts.Length == 2)
            .ToDictionary(parts => parts[0], parts => parts[1], StringComparer.Ordinal);
        Assert.Equal(leader.ToString(System.Globalization.CultureInfo.InvariantCulture), fields["LeaderId"]);
        Assert.True(long.Parse(fields["HighWatermark"], System.Globalization.CultureInfo.InvariantCulture) > 0);
        Assert.All(voters, id => Assert.Contains($"\"id\": {id}", fields["CurrentVoters"], StringComparison.Ordinal));

        // NodeId, DirectoryId, LogEndOffset, Lag, LastFetchTimestamp, LastCaughtUpTimestamp, Status
        var replication = await RunOkAsync("kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP describe --replication", follower);
        output.WriteLine(replication.Stdout);
        var rows = Columns(replication.Stdout).Where(c => c.Length >= 7 && int.TryParse(c[0], out _)).ToList();
        Assert.Equal(voters, rows.Select(c => int.Parse(c[0], System.Globalization.CultureInfo.InvariantCulture)).Order());
        Assert.Equal("Leader", Assert.Single(rows, c => c[0] == leader.ToString(System.Globalization.CultureInfo.InvariantCulture))[^1]);
        Assert.All(rows.Where(c => c[^1] == "Follower"), c =>
            Assert.True(long.Parse(c[2], System.Globalization.CultureInfo.InvariantCulture) > 0, $"the leader does not know how far node {c[0]} is"));
        Assert.Equal(voters.Count - 1, rows.Count(c => c[^1] == "Follower"));
    }

    // #341 — Kafka's own tool takes a voter out of the quorum of the metadata log and puts it back, asked at a broker
    // that does not lead the log: the change is the leader's to make, and the broker hands it on.
    [Fact(Timeout = 240_000)]
    public async Task KafkaMetadataQuorumRemovesAControllerAndAddsItAgain()
    {
        const string NoDirectory = "AAAAAAAAAAAAAAAAAAAAAA"; // Kafka's zero id: the voters of the configuration have none
        const string Directory = "JgxuGe9URy-E-ceaL04lTw";
        var cluster = fixture.ClusterOrSkip();
        var asked = cluster.Running.First(b => !b.IsController);
        var leader = cluster.Running.Single(b => b.IsController).BrokerId;
        var changed = cluster.Running.First(b => !b.IsController && b.BrokerId != asked.BrokerId).BrokerId;
        var id = changed.ToString(System.Globalization.CultureInfo.InvariantCulture);

        // The broker hands the change to the controller it knows; the signal is taken before each look.
        while (true)
        {
            var membership = asked.ClusterState!.MembershipChanged;
            if (asked.ClusterState.ControllerId == leader)
                break;
            await membership.WaitAsync(TestContext.Current.CancellationToken);
        }

        var removal = await RunOkAsync(
            $"kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP remove-controller --controller-id {id} --controller-directory-id {NoDirectory}", asked);
        output.WriteLine(removal.Stdout);
        var without = await QuorumStatusAsync(asked);
        Assert.False(NamesNode(without["CurrentVoters"], id), "the removed node is still among the voters");
        Assert.True(NamesNode(without["CurrentObservers"], id), "the removed node does not follow the log as an observer");

        // add-controller is run on the controller to add: it reads the node's id and listener from its properties and
        // its directory id from the meta.properties of its log directory, and names them to the cluster.
        var addition = await RunOkAsync(
            $"mkdir -p /tmp/voter-{id} && "
            + $"printf 'version=1\\ncluster.id=4L6g3nShT-eMCtK--X86sw\\nnode.id={id}\\ndirectory.id={Directory}\\n' > /tmp/voter-{id}/meta.properties && "
            + $"printf 'process.roles=controller\\nnode.id={id}\\ncontroller.quorum.bootstrap.servers=localhost:9093\\ncontroller.listener.names=CONTROLLER\\n"
            + $"listeners=CONTROLLER://voter-{id}.test:9093\\nlog.dirs=/tmp/voter-{id}\\n' > /tmp/voter-{id}.properties && "
            + $"kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP --command-config /tmp/voter-{id}.properties add-controller", asked);
        output.WriteLine(addition.Stdout);
        var with = await QuorumStatusAsync(asked);
        Assert.True(NamesNode(with["CurrentVoters"], id), "the added node is not among the voters");
        Assert.Contains(Directory, with["CurrentVoters"], StringComparison.Ordinal);
        Assert.False(NamesNode(with["CurrentObservers"], id), "the added node is still among the observers");

        // A second addition of the same node is refused with Kafka's error.
        var again = await fixture.RunAsync(
            $"kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP --command-config /tmp/voter-{id}.properties add-controller",
            asked, TestContext.Current.CancellationToken);
        output.WriteLine(again.Stdout + again.Stderr);
        Assert.NotEqual(0, again.ExitCode);
        Assert.Contains("DuplicateVoterException", again.Stdout + again.Stderr, StringComparison.Ordinal);
    }

    [Fact(Timeout = 240_000)]
    public async Task KafkaReassignPartitionsMovesAPartitionWithItsRecords()
    {
        // #249: the tool's --execute was accepted, and its --verify said "still in progress" for good.
        var cluster = fixture.ClusterOrSkip();
        var (topic, group) = Names("move");
        var bootstrap = cluster.Running.First();
        var plan = $$"""{"version":1,"partitions":[{"topic":"{{topic}}","partition":0,"replicas":[3,1]}]}""";
        await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --replica-assignment 1:2", bootstrap);
        await RunOkAsync($"seq 1 {Records} | kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic {topic}", bootstrap);

        var begun = await RunOkAsync(
            $"echo '{plan}' > /tmp/{topic}.json && kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --reassignment-json-file /tmp/{topic}.json --execute",
            bootstrap);
        output.WriteLine(begun.Stdout);
        Assert.Contains("Successfully started partition reassignment", begun.Stdout, StringComparison.Ordinal);

        var tp = new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = 0 };
        Assert.True(await bootstrap.WaitForAsync(
            () => bootstrap.ClusterState!.ReplicasOf(tp).SequenceEqual([3, 1]), TimeSpan.FromSeconds(60)), "the partition did not move");
        var verified = await RunOkAsync(
            $"kafka-reassign-partitions.sh --bootstrap-server $BOOTSTRAP --reassignment-json-file /tmp/{topic}.json --verify", bootstrap);
        output.WriteLine(verified.Stdout);
        Assert.Contains($"Reassignment of partition {topic}-0 is completed", verified.Stdout, StringComparison.Ordinal);

        var consumed = await fixture.RunAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {topic} --group {group} --from-beginning --max-messages {Records} --timeout-ms 60000",
            bootstrap, TestContext.Current.CancellationToken);
        Assert.Equal(Records, Lines(consumed.Stdout));
    }

    // Whether a list of `describe --status` names the node: {"id": 3} or {"id": 3, "directoryId": ..., ...}.
    private static bool NamesNode(string list, string id) =>
        System.Text.RegularExpressions.Regex.IsMatch(list, $"\"id\": {id}[,}}]", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    // The fields of `kafka-metadata-quorum.sh describe --status`, by their labels.
    private async Task<Dictionary<string, string>> QuorumStatusAsync(SurgewaveRuntime bootstrap)
    {
        var status = await RunOkAsync("kafka-metadata-quorum.sh --bootstrap-server $BOOTSTRAP describe --status", bootstrap);
        output.WriteLine(status.Stdout);
        return status.Stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(line => line.Split(':', 2, StringSplitOptions.TrimEntries))
            .Where(parts => parts.Length == 2)
            .ToDictionary(parts => parts[0], parts => parts[1], StringComparer.Ordinal);
    }

    /// <summary>The value that follows a label in a row of <c>kafka-topics --describe</c>.</summary>
    private static string After(string[] row, string label) => row[Array.IndexOf(row, label) + 1];

    private static (string Topic, string Group) Names(string scenario)
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        return ($"java-cluster-{scenario}-{suffix}", $"g-{scenario}-{suffix}");
    }

    // The number of partitions each member of the group holds, one entry per member.
    private async Task<List<int>> MemberPartitionsAsync(string group, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(
            $"kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group {group} --members", bootstrap, TestContext.Current.CancellationToken);
        // GROUP, CONSUMER-ID, HOST, CLIENT-ID, #PARTITIONS
        return [.. Columns(result.Stdout)
            .Where(c => c.Length >= 5 && c[0] == group)
            .Select(c => int.TryParse(c[4], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var partitions) ? partitions : 0)];
    }

    // The sum of the group's committed offsets; a partition without one counts 0.
    private async Task<long> CommittedAsync(string group, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(
            $"kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group {group}", bootstrap, TestContext.Current.CancellationToken);
        // GROUP, TOPIC, PARTITION, CURRENT-OFFSET, LOG-END-OFFSET, LAG, ...
        return Columns(result.Stdout)
            .Where(c => c.Length >= 6 && c[0] == group)
            .Sum(c => long.TryParse(c[3], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var o) ? o : 0);
    }

    private static int Lines(string output) => output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Length;

    /// <summary>The tools' tables, one row per line; columns are padded with spaces, tabs or both.</summary>
    private static IEnumerable<string[]> Columns(string output) =>
        output.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(l => l.Split([' ', '\t', '\r'], StringSplitOptions.RemoveEmptyEntries))
            .Where(c => c.Length > 0);

    private async Task<ExecResult> RunOkAsync(string command, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(command, bootstrap, TestContext.Current.CancellationToken);
        Assert.True(result.ExitCode == 0, $"`{command}` exited with {result.ExitCode}:\n{result.Stdout}\n{result.Stderr}");
        return result;
    }
}

/// <summary>
/// The group slice of <see cref="JavaClientClusterTests"/> that stops the group's coordinator (#205, #224): a cluster of
/// its own, so no other test meets a stopped broker.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class JavaClientClusterFailoverTests(JavaClusterFixture fixture, ITestOutputHelper output) : IClassFixture<JavaClusterFixture>
{
    private const int Records = 300;

    [Fact(Timeout = 300_000)]
    public async Task AGroupResumesFromItsCommittedOffsetsAfterItsCoordinatorIsStopped()
    {
        var cluster = fixture.ClusterOrSkip();
        var (topic, group) = Names("resume");
        var coordinator = cluster.CoordinatorOf(CoordinatorKind.Group, group);
        var survivor = cluster.Running.First(b => b != coordinator);
        output.WriteLine($"{group} is coordinated by broker {coordinator.BrokerId}; the client uses broker {survivor.BrokerId}");
        await RunOkAsync($"kafka-topics.sh --bootstrap-server $BOOTSTRAP --create --topic {topic} --partitions 3 --replication-factor 3", survivor);
        await RunOkAsync($"seq 1 {Records} | kafka-console-producer.sh --bootstrap-server $BOOTSTRAP --topic {topic}", survivor);

        await RunOkAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {topic} --group {group} --from-beginning --max-messages {Records / 2} --timeout-ms 60000",
            survivor);
        var committed = await CommittedAsync(group, survivor);
        Assert.InRange(committed, 1, Records);

        await cluster.StopAsync(coordinator);

        // Another broker coordinates the group now, read from __consumer_offsets: the same offsets, and the rest of the
        // records after them.
        Assert.True(await ClientDrive.UntilAsync(
                async () => await CommittedAsync(group, survivor) == committed, TimeSpan.FromSeconds(120)),
            "the group's committed offsets did not survive its coordinator");
        var rest = await fixture.RunAsync(
            $"kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic {topic} --group {group} --timeout-ms 20000",
            survivor, TestContext.Current.CancellationToken);
        Assert.Equal(Records - committed, Lines(rest.Stdout));
    }

    private static (string Topic, string Group) Names(string scenario)
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        return ($"java-cluster-{scenario}-{suffix}", $"g-{scenario}-{suffix}");
    }

    private async Task<int> MembersAsync(string group, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(
            $"kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group {group} --members", bootstrap, TestContext.Current.CancellationToken);
        // GROUP, CONSUMER-ID, HOST, CLIENT-ID, #PARTITIONS
        return Columns(result.Stdout).Count(c => c.Length >= 5 && c[0] == group);
    }

    // The sum of the group's committed offsets; a partition without one counts 0.
    private async Task<long> CommittedAsync(string group, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(
            $"kafka-consumer-groups.sh --bootstrap-server $BOOTSTRAP --describe --group {group}", bootstrap, TestContext.Current.CancellationToken);
        // GROUP, TOPIC, PARTITION, CURRENT-OFFSET, LOG-END-OFFSET, LAG, ...
        return Columns(result.Stdout)
            .Where(c => c.Length >= 6 && c[0] == group)
            .Sum(c => long.TryParse(c[3], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var o) ? o : 0);
    }

    private static int Lines(string output) => output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Length;

    /// <summary>The tools' tables, one row per line; columns are padded with spaces, tabs or both.</summary>
    private static IEnumerable<string[]> Columns(string output) =>
        output.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(l => l.Split([' ', '\t', '\r'], StringSplitOptions.RemoveEmptyEntries))
            .Where(c => c.Length > 0);

    private async Task<ExecResult> RunOkAsync(string command, SurgewaveRuntime bootstrap)
    {
        var result = await fixture.RunAsync(command, bootstrap, TestContext.Current.CancellationToken);
        Assert.True(result.ExitCode == 0, $"`{command}` exited with {result.ExitCode}:\n{result.Stdout}\n{result.Stderr}");
        return result;
    }
}
