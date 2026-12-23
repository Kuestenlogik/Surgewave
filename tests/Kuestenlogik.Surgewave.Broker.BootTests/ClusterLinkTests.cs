using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A cluster link of the shipped broker (#7): mirrors of a remote cluster's topics that clients read and cannot write,
/// with the offsets, the configuration and the consumer groups of the original, until they are promoted.
/// </summary>
[Trait("Category", "Integration")]
public sealed class ClusterLinkTests : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);
    private static readonly string[] Fast =
        ["--Surgewave:GeoReplicationEnabled=true", "--Surgewave:GroupInitialRebalanceDelayMs=0"];

    private readonly HttpClient _http = new();
    private readonly List<string> _dirs = [];

    /// <summary>
    /// Two brokers link to two others. Each of the partitions has its leader somewhere among two on either side, so a
    /// link that asked one broker for all of them, or wrote to partitions its broker does not lead, would lose half.
    /// </summary>
    [Fact(Timeout = 240_000)]
    public async Task AClusterMirrorsAnotherOne_WhicheverBrokersLead_AndTakesOverFromIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var clusters = await Task.WhenAll(StartClusterAsync(ct), StartClusterAsync(ct));
        var (source, target) = (clusters[0], clusters[1]);
        await using var s1 = source[0];
        await using var s2 = source[1];
        await using var t1 = target[0];
        await using var t2 = target[1];

        using var sourceAdmin = Admin(s1);
        using var targetAdmin = Admin(t2);
        await sourceAdmin.CreateTopicsAsync(
        [
            new TopicSpecification { Name = "orders", NumPartitions = 4, ReplicationFactor = 1, Configs = new() { ["retention.ms"] = "123456789" } },
            new TopicSpecification { Name = "ignored", NumPartitions = 1, ReplicationFactor = 1 },
        ]);
        await ProduceAsync(s1, "orders", 4, 0, 200);
        Commit(s1, "billing", [.. Enumerable.Range(0, 4).Select(p => new TopicPartitionOffset("orders", p, 20))]);

        // Made at one broker, over the second bootstrap server: the first does not answer.
        var made = await PostAsync(t1, "", new
        {
            linkId = "west", remoteBootstrapServers = $"127.0.0.1:{TestPorts.Reserve()},{s2.BootstrapServers}",
            topicFilter = "^orders$",
        }, ct);
        Assert.Equal(HttpStatusCode.Created, made.Status);
        Assert.Equal("Active", made.Body.GetProperty("state").GetString());

        // The same records at the same offsets, read at either broker.
        await UntilMirroredAsync(t2, "west", "orders", 200, ct);
        Assert.Equal(await ReadAsync(s1, "orders", 4, 200), await ReadAsync(t2, "orders", 4, 200));
        Assert.Equal("123456789", await KafkaWire.TopicConfigAsync(t1.KafkaPort, "orders", "retention.ms", ct));
        Assert.Equal("west", await KafkaWire.TopicConfigAsync(t2.KafkaPort, "orders", "surgewave.mirror.link", ct));
        Assert.DoesNotContain(targetAdmin.GetMetadata(Bound).Topics, t => t.Topic == "ignored");
        Assert.All((await KafkaWire.MetadataAsync(t1.KafkaPort, "orders", ct)).Leaders.Values.Distinct(), id => Assert.InRange(id, 1, 2));
        await UntilOffsetsAsync(t1, "billing", "orders", 4, 20, ct);

        // Neither broker takes a record, and no admin makes it writable or larger.
        foreach (var broker in target)
        {
            var refused = await Assert.ThrowsAnyAsync<ProduceException<string, string>>(() => ProduceAsync(broker, "orders", 4, 0, 1));
            Assert.Equal(ErrorCode.InvalidRequest, refused.Error.Code);
        }
        await Assert.ThrowsAsync<CreatePartitionsException>(() => targetAdmin.CreatePartitionsAsync(
            [new PartitionsSpecification { Topic = "orders", IncreaseTo = 9 }]));

        // The original grows, and is configured anew.
        await sourceAdmin.CreatePartitionsAsync([new PartitionsSpecification { Topic = "orders", IncreaseTo = 6 }]);
        await sourceAdmin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
        {
            [new ConfigResource { Type = ResourceType.Topic, Name = "orders" }] =
                [new ConfigEntry { Name = "retention.ms", Value = "987654321", IncrementalOperation = AlterConfigOpType.Set }],
        });
        await ProduceAsync(s1, "orders", 6, 200, 60);
        await UntilMirroredAsync(t1, "west", "orders", 260, ct);
        Assert.True(await ClientDrive.UntilAsync(
            async () => await KafkaWire.TopicConfigAsync(t2.KafkaPort, "orders", "retention.ms", ct) == "987654321", Bound, ct), t1.Dump());

        // The other broker of the cluster promotes it.
        Commit(s1, "billing", [new TopicPartitionOffset("orders", 0, 30)]);
        var promoted = await PostAsync(t2, "/west/mirror-topics/orders/promote?timeoutSeconds=30", null, ct);
        Assert.True(promoted.Status == HttpStatusCode.OK, $"{promoted.Body}\n{t2.Dump()}");
        await ProduceUntilTakenAsync(t1, "orders", ct);

        // It is not mirrored any more, nor made a mirror again.
        await ProduceAsync(s1, "orders", 6, 1000, 60);
        await Task.Delay(TimeSpan.FromSeconds(2), ct);
        Assert.Equal(261, (await EndsAsync(t1, "orders", 6)).Sum());
        Assert.Empty((await GetAsync(t1, "/west/mirror-topics", ct)).GetProperty("mirrorTopics").EnumerateArray());
    }

    /// <summary>
    /// The link signs in, survives the end of either side, and goes on where the remote's retention lets it; a mirror
    /// that is behind is not promoted.
    /// </summary>
    [Fact(Timeout = 240_000)]
    public async Task ALinkThatSignsIn_OutlivesBothItsEnds_AndDoesNotPromoteWhatIsBehind()
    {
        var ct = TestContext.Current.CancellationToken;
        string[] secured =
        [
            "--Surgewave:Security:SaslEnabled=true", "--Surgewave:Security:SaslMechanisms:0=PLAIN",
            "--Surgewave:Security:Users:0=link:secret",
        ];
        string[] linking =
        [
            .. Fast,
            "--Surgewave:ClusterLinks:0:LinkId=west", "--Surgewave:ClusterLinks:0:TopicFilter=^events$",
            "--Surgewave:ClusterLinks:0:SecurityProtocol=SASL_PLAINTEXT", "--Surgewave:ClusterLinks:0:SaslMechanism=PLAIN",
            "--Surgewave:ClusterLinks:0:SaslUsername=link", "--Surgewave:ClusterLinks:0:SaslPassword=secret",
            // Long enough that a fetch still stands at the remote cluster when the link is paused and something is written.
            "--Surgewave:ClusterLinks:0:TopicPrefix=west.", "--Surgewave:ClusterLinks:0:FetchIntervalMs=2000",
            "--Surgewave:ClusterLinks:0:MetadataSyncIntervalMs=500", "--Surgewave:ClusterLinks:0:ConsumerOffsetSyncIntervalMs=500",
        ];
        var (sourcePorts, targetPorts) = (BrokerPorts.Reserve(), BrokerPorts.Reserve());
        var (sourceDir, targetDir) = (NewDir(), NewDir());
        linking = [.. linking, $"--Surgewave:ClusterLinks:0:RemoteBootstrapServers=127.0.0.1:{sourcePorts.Kafka}"];

        // The remote cluster comes after the link to it.
        var target = await BrokerProcess.StartAsync(targetDir, targetPorts, ct, linking);
        try
        {
            Assert.True(await ClientDrive.UntilAsync(async () => await StateAsync(target, ct) == "Error", Bound, ct), target.Dump());
            var source = await BrokerProcess.StartAsync(sourceDir, sourcePorts, ct, secured);
            try
            {
                using (var admin = Admin(source, secured: true))
                    await admin.CreateTopicsAsync([new TopicSpecification { Name = "events", NumPartitions = 1, ReplicationFactor = 1 }]);
                await ProduceAsync(source, "events", 1, 0, 10, secured: true);
                await UntilMirroredAsync(target, "west", "west.events", 10, ct);

                // Both sides end and come back; a broker in between is not asked for twice what it has.
                await source.DisposeAsync();
                await target.DisposeAsync();
                source = await BrokerProcess.StartAsync(sourceDir, sourcePorts, ct, secured);
                target = await BrokerProcess.StartAsync(targetDir, targetPorts, ct, linking);
                await ProduceAsync(source, "events", 1, 10, 10, secured: true);
                await UntilMirroredAsync(target, "west", "west.events", 20, ct);
                var refused = await Assert.ThrowsAnyAsync<ProduceException<string, string>>(() => ProduceAsync(target, "west.events", 1, 0, 1));
                Assert.Equal(ErrorCode.InvalidRequest, refused.Error.Code);

                // The remote cluster ends under the mirror.
                await source.DisposeAsync();
                Assert.True(await ClientDrive.UntilAsync(async () => await StateAsync(target, ct) == "Error", Bound, ct), target.Dump());
                source = await BrokerProcess.StartAsync(sourceDir, sourcePorts, ct, secured);
                Assert.True(await ClientDrive.UntilAsync(async () => await StateAsync(target, ct) == "Active", Bound, ct), target.Dump());

                // Paused, it falls behind, and further than the remote keeps its records.
                Assert.Equal(HttpStatusCode.OK, (await PostAsync(target, "/west/pause", null, ct)).Status);
                await ProduceAsync(source, "events", 1, 20, 10, secured: true);
                var early = await PostAsync(target, "/west/mirror-topics/west.events/promote?timeoutSeconds=1", null, ct);
                Assert.Equal(HttpStatusCode.Conflict, early.Status);
                Assert.Contains("10 records behind", early.Body.GetProperty("message").GetString(), StringComparison.Ordinal);
                Assert.Equal(20, (await EndsAsync(target, "west.events", 1))[0]);

                using (var admin = Admin(source, secured: true))
                    await admin.DeleteRecordsAsync([new TopicPartitionOffset("events", 0, 25)]);
                Assert.Equal(HttpStatusCode.OK, (await PostAsync(target, "/west/resume", null, ct)).Status);
                await UntilMirroredAsync(target, "west", "west.events", 30, ct);

                // And without the remote cluster, what there is can be had.
                await source.DisposeAsync();
                var blind = await PostAsync(target, "/west/mirror-topics/west.events/promote?timeoutSeconds=1", null, ct);
                Assert.Equal(HttpStatusCode.Conflict, blind.Status);
                Assert.Equal(HttpStatusCode.OK, (await PostAsync(target, "/west/mirror-topics/west.events/failover", null, ct)).Status);
                await ProduceAsync(target, "west.events", 1, 30, 1);
                Assert.Equal(31, (await EndsAsync(target, "west.events", 1))[0]);
            }
            finally
            {
                await source.DisposeAsync();
            }
        }
        finally
        {
            await target.DisposeAsync();
        }
    }

    /// <summary>Two brokers mirror the same topic from each other, and neither mirrors a mirror.</summary>
    [Fact(Timeout = 180_000)]
    public async Task TwoClustersMirrorEachOther_UnderAPrefix()
    {
        var ct = TestContext.Current.CancellationToken;
        var brokers = await Task.WhenAll(
            BrokerProcess.StartAsync(NewDir(), ct, Fast), BrokerProcess.StartAsync(NewDir(), ct, Fast));
        await using var east = brokers[0];
        await using var west = brokers[1];
        foreach (var (broker, first) in new[] { (east, 0), (west, 100) })
        {
            using var admin = Admin(broker);
            await admin.CreateTopicsAsync([new TopicSpecification { Name = "orders", NumPartitions = 1, ReplicationFactor = 1 }]);
            await ProduceAsync(broker, "orders", 1, first, 5);
        }

        foreach (var (here, there, name) in new[] { (east, west, "west"), (west, east, "east") })
        {
            var made = await PostAsync(here, "", new
            {
                linkId = name, remoteBootstrapServers = there.BootstrapServers, topicPrefix = name + ".",
                topicExcludes = new[] { "surgewave-connect-configs", "surgewave-connect-offsets", "surgewave-connect-status" },
            }, ct);
            Assert.Equal("Active", made.Body.GetProperty("state").GetString());
        }

        await UntilMirroredAsync(east, "west", "west.orders", 5, ct);
        await UntilMirroredAsync(west, "east", "east.orders", 5, ct);
        Assert.Equal(["0:104"], (await ReadAsync(east, "west.orders", 1, 5))[^1..]);

        // The command line tells the same.
        string[] cli = ["--broker-url", $"http://127.0.0.1:{east.RestPort}", "--format", "plain"];
        var (exitCode, output) = await SurgewaveCli.RunAsync(ct, ["link", "describe", "--link-id", "west", .. cli]);
        Assert.True(exitCode == 0 && output.Contains("west.orders\torders\t1\t0\t", StringComparison.Ordinal), output);

        // Each keeps writing to its own, and the round that would find the other's mirror finds nothing to do.
        await ProduceAsync(east, "orders", 1, 5, 1);
        await UntilMirroredAsync(west, "east", "east.orders", 6, ct);
        foreach (var broker in brokers)
        {
            await PostAsync(broker, broker == east ? "/west/pause" : "/east/pause", null, ct);
            await PostAsync(broker, broker == east ? "/west/resume" : "/east/resume", null, ct);
        }
        await Task.Delay(TimeSpan.FromSeconds(1), ct);
        using var look = Admin(east);
        Assert.Equal(["orders", "west.orders"], look.GetMetadata(Bound).Topics.Select(t => t.Topic)
            .Where(t => !t.StartsWith('_') && !t.StartsWith("surgewave-connect-", StringComparison.Ordinal)).Order());

        (exitCode, output) = await SurgewaveCli.RunAsync(ct, ["mirror", "promote", "west.orders", "--link", "west", "--wait", "20", .. cli]);
        Assert.True(exitCode == 0, output);
        (exitCode, output) = await SurgewaveCli.RunAsync(ct, ["mirror", "promote", "west.orders", "--link", "west", .. cli]);
        Assert.True(exitCode == 1 && output.Contains("not a mirror topic", StringComparison.Ordinal), output);
    }

    /// <summary>The credentials of SCRAM are of the remote cluster's making, and its ACLs come along with the topics.</summary>
    [Fact(Timeout = 180_000)]
    public async Task ALinkSignsInWithScram_AndTakesTheAclsOver()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var source = await BrokerProcess.StartAsync(NewDir(), ct,
            "--Surgewave:Security:SaslEnabled=true", "--Surgewave:Security:SaslMechanisms:0=PLAIN",
            "--Surgewave:Security:SaslMechanisms:1=SCRAM-SHA-512", "--Surgewave:Security:Users:0=link:secret",
            "--Surgewave:Security:AclEnabled=true", "--Surgewave:Security:SuperUsers:0=User:link");
        var acl = new AclBinding
        {
            Pattern = new ResourcePattern { Type = ResourceType.Topic, Name = "orders", ResourcePatternType = ResourcePatternType.Literal },
            Entry = new AccessControlEntry { Principal = "User:reader", Host = "*", Operation = AclOperation.Read, PermissionType = AclPermissionType.Allow },
        };
        using (var admin = Admin(source, secured: true))
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = "orders", NumPartitions = 1, ReplicationFactor = 1 }]);
            await admin.CreateAclsAsync([acl]);
            await admin.AlterUserScramCredentialsAsync(
            [
                new UserScramCredentialUpsertion
                {
                    User = "link", Password = "scrambled"u8.ToArray(),
                    ScramCredentialInfo = new ScramCredentialInfo { Mechanism = ScramMechanism.ScramSha512, Iterations = 4096 },
                },
            ]);
        }
        await ProduceAsync(source, "orders", 1, 0, 3, secured: true);

        await using var target = await BrokerProcess.StartAsync(NewDir(), ct,
        [
            .. Fast, "--Surgewave:Security:AclEnabled=true", "--Surgewave:Security:AllowAnonymous=true",
            "--Surgewave:Security:SuperUsers:0=User:ANONYMOUS",
            "--Surgewave:ClusterLinks:0:LinkId=west", $"--Surgewave:ClusterLinks:0:RemoteBootstrapServers={source.BootstrapServers}",
            "--Surgewave:ClusterLinks:0:SecurityProtocol=SASL_PLAINTEXT", "--Surgewave:ClusterLinks:0:SaslMechanism=SCRAM-SHA-512",
            "--Surgewave:ClusterLinks:0:SaslUsername=link", "--Surgewave:ClusterLinks:0:SaslPassword=scrambled",
            "--Surgewave:ClusterLinks:0:SyncAcls=true", "--Surgewave:ClusterLinks:0:MetadataSyncIntervalMs=500",
            "--Surgewave:ClusterLinks:0:TopicFilter=^orders$",
        ]);

        await UntilMirroredAsync(target, "west", "orders", 3, ct);
        using var local = Admin(target);
        var filter = new AclBindingFilter
        {
            PatternFilter = new ResourcePatternFilter { Type = ResourceType.Topic, ResourcePatternType = ResourcePatternType.Any },
            EntryFilter = new AccessControlEntryFilter { Operation = AclOperation.Any, PermissionType = AclPermissionType.Any },
        };
        Assert.True(await ClientDrive.UntilAsync(
            async () => (await local.DescribeAclsAsync(filter)).AclBindings.Any(b => b.Entry.Principal == "User:reader"), Bound, ct), target.Dump());
        Assert.Equal(acl.Entry.Operation, Assert.Single((await local.DescribeAclsAsync(filter)).AclBindings).Entry.Operation);

        using (var admin = Admin(source, secured: true))
            await admin.DeleteAclsAsync([filter]);
        Assert.True(await ClientDrive.UntilAsync(
            async () => (await local.DescribeAclsAsync(filter)).AclBindings.Count == 0, Bound, ct), target.Dump());
    }

    private async Task<BrokerProcess[]> StartClusterAsync(CancellationToken ct)
    {
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", ports.Select((p, i) => $"{i + 1}:127.0.0.1:{p.Kafka}:{p.Replication}"));
        var voters = string.Join(",", ports.Select((p, i) => $"{i + 1}@127.0.0.1:{p.Replication}"));
        return await Task.WhenAll(ports.Select((p, i) => BrokerProcess.StartAsync(NewDir(), p, ct,
        [
            .. Fast, $"--Surgewave:BrokerId={i + 1}", $"--Surgewave:ClusterNodes={nodes}", $"--Surgewave:ControllerQuorumVoters={voters}",
        ])));
    }

    private string NewDir()
    {
        var dir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        _dirs.Add(dir);
        return dir;
    }

    private static T Secured<T>(T config, bool secured) where T : ClientConfig
    {
        if (secured)
        {
            config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
            config.SaslMechanism = SaslMechanism.Plain;
            config.SaslUsername = "link";
            config.SaslPassword = "secret";
        }
        return config;
    }

    private static IAdminClient Admin(BrokerProcess broker, bool secured = false)
        => new AdminClientBuilder(Secured(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }, secured)).Build();

    // One record after the other to each partition in turn, so what is where follows from the numbers.
    private static async Task ProduceAsync(BrokerProcess broker, string topic, int partitions, int first, int count, bool secured = false)
    {
        using var producer = new ProducerBuilder<string, string>(Secured(
            new ProducerConfig { BootstrapServers = broker.BootstrapServers, LingerMs = 0, MessageTimeoutMs = 30_000 }, secured)).Build();
        await Task.WhenAll(Enumerable.Range(first, count).Select(i => producer.ProduceAsync(
            new TopicPartition(topic, i % partitions), new Message<string, string> { Key = $"k{i}", Value = $"{i}" })));
    }

    // Every broker learns of the promotion on its own time.
    private static Task ProduceUntilTakenAsync(BrokerProcess broker, string topic, CancellationToken ct)
        => ClientDrive.UntilAsync(async () =>
        {
            try
            {
                await ProduceAsync(broker, topic, 6, 0, 1);
                return true;
            }
            catch (ProduceException<string, string> ex) when (ex.Error.Code == ErrorCode.InvalidRequest)
            {
                return false;
            }
        }, Bound, ct);

    private static void Commit(BrokerProcess broker, string group, List<TopicPartitionOffset> offsets)
    {
        using var consumer = Consumer(broker, group);
        consumer.Commit(offsets);
    }

    private static IConsumer<string, string> Consumer(BrokerProcess broker, string group)
        => new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = broker.BootstrapServers, GroupId = group, EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Error, EnablePartitionEof = false,
        }).Build();

    // partition:value in the order of the offsets, with the offset where there is a gap before it.
    private static async Task<List<string>> ReadAsync(BrokerProcess broker, string topic, int partitions, int count)
        => await Task.Run(() =>
        {
            using var consumer = Consumer(broker, $"reader-{Guid.NewGuid():N}");
            consumer.Assign(Enumerable.Range(0, partitions).Select(p => new TopicPartitionOffset(topic, p, Offset.Beginning)));
            var read = new List<(int Partition, long Offset, string Value)>();
            var until = DateTime.UtcNow + Bound;
            while (read.Count < count && DateTime.UtcNow < until)
            {
                if (consumer.Consume(TimeSpan.FromMilliseconds(500)) is { } record)
                    read.Add((record.Partition, record.Offset, record.Message.Value));
            }
            Assert.All(read.GroupBy(r => r.Partition), p => Assert.Equal(Enumerable.Range(0, p.Count()).Select(i => (long)i), p.Select(r => r.Offset)));
            return read.Order().Select(r => $"{r.Partition}:{r.Value}").ToList();
        });

    private static Task<long[]> EndsAsync(BrokerProcess broker, string topic, int partitions) => Task.Run(() =>
    {
        using var consumer = Consumer(broker, "ends");
        return Enumerable.Range(0, partitions)
            .Select(p => consumer.QueryWatermarkOffsets(new TopicPartition(topic, p), Bound).High.Value).ToArray();
    });

    private async Task UntilMirroredAsync(BrokerProcess broker, string link, string topic, long records, CancellationToken ct)
    {
        JsonElement last = default;
        Assert.True(await ClientDrive.UntilAsync(async () =>
        {
            // A link made at another broker takes its way over the metadata log.
            using var answer = await _http.GetAsync(Address(broker, $"/{link}/mirror-topics"), ct);
            if (answer.StatusCode == HttpStatusCode.NotFound)
                return false;
            last = await answer.EnsureSuccessStatusCode().Content.ReadFromJsonAsync<JsonElement>(ct);
            return last.GetProperty("mirrorTopics").EnumerateArray().FirstOrDefault(t => t.GetProperty("topic").GetString() == topic)
                    is { ValueKind: JsonValueKind.Object } mirror
                && mirror.GetProperty("lagMessages") is { ValueKind: JsonValueKind.Number } lag && lag.GetInt64() == 0
                && mirror.GetProperty("partitions").EnumerateArray().Sum(p => p.GetProperty("endOffset").GetInt64()) == records;
        }, Bound, ct), $"{last}\n{broker.Dump()}");
    }

    private static async Task UntilOffsetsAsync(BrokerProcess broker, string group, string topic, int partitions, long offset, CancellationToken ct)
        => Assert.True(await ClientDrive.UntilAsync(() => Task.Run(() =>
        {
            using var consumer = Consumer(broker, group);
            return consumer.Committed(Enumerable.Range(0, partitions).Select(p => new TopicPartition(topic, p)), Bound)
                .TrueForAll(o => o.Offset == offset);
        }), Bound, ct), broker.Dump());

    private async Task<string?> StateAsync(BrokerProcess broker, CancellationToken ct)
        => (await GetAsync(broker, "/west", ct)).GetProperty("state").GetString();

    private async Task<JsonElement> GetAsync(BrokerProcess broker, string path, CancellationToken ct)
        => await _http.GetFromJsonAsync<JsonElement>(Address(broker, path), ct);

    private async Task<(HttpStatusCode Status, JsonElement Body)> PostAsync(BrokerProcess broker, string path, object? body, CancellationToken ct)
    {
        using var answer = body is null
            ? await _http.PostAsync(Address(broker, path), null, ct)
            : await _http.PostAsJsonAsync(Address(broker, path), body, ct);
        return (answer.StatusCode, await answer.Content.ReadFromJsonAsync<JsonElement>(ct));
    }

    private static Uri Address(BrokerProcess broker, string path) => new($"http://127.0.0.1:{broker.RestPort}/api/cluster-links{path}");

    public void Dispose()
    {
        _http.Dispose();
        foreach (var dir in _dirs)
            BrokerProcess.TryDelete(dir);
    }
}
