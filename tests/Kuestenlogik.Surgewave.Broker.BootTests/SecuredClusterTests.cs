using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A cluster with SASL and ACLs, whose brokers ask every client for its rights. One of the brokers it names never comes,
/// so the others are finalized to the Kafka wire: on it a broker reports in-sync replicas and writes transaction markers to
/// the clients' listener of another, where it is a client that did not sign in. They go to the replication listener instead.
/// </summary>
[Trait("Category", "Integration")]
public sealed class SecuredClusterTests : IDisposable
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    private readonly List<string> _dirs = [];

    [Fact(Timeout = 240_000)]
    public async Task TheBrokersReachOneAnother_WhileClientsAreAskedForTheirRights()
    {
        var ct = TestContext.Current.CancellationToken;
        var ports = new[] { BrokerPorts.Reserve(), BrokerPorts.Reserve(), BrokerPorts.Reserve() };
        var nodes = string.Join(",", ports.Select((p, i) => $"{i + 1}:127.0.0.1:{p.Kafka}:{p.Replication}"));
        var voters = string.Join(",", ports.Take(2).Select((p, i) => $"{i + 1}@127.0.0.1:{p.Replication}"));
        var brokers = await Task.WhenAll(ports.Take(2).Select((p, i) => BrokerProcess.StartAsync(NewDir(), p, ct,
        [
            $"--Surgewave:BrokerId={i + 1}", $"--Surgewave:ClusterNodes={nodes}", $"--Surgewave:ControllerQuorumVoters={voters}",
            "--Surgewave:OffsetsTopicReplicationFactor=2", "--Surgewave:TransactionStateLogReplicationFactor=2",
            "--Surgewave:Connect:Enabled=false",
            "--Surgewave:Security:SaslEnabled=true", "--Surgewave:Security:Users:0=admin:secret",
            "--Surgewave:Security:AclEnabled=true", "--Surgewave:Security:SuperUsers:0=User:admin",
        ])));
        await using var first = brokers[0];
        await using var second = brokers[1];

        // Four partitions on two brokers: each leads some of them, so markers and reports go both ways.
        using (var admin = new AdminClientBuilder(Config(new AdminClientConfig(), brokers)).Build())
        {
            Assert.True(await ClientDrive.UntilAsync(async () =>
            {
                try
                {
                    await admin.CreateTopicsAsync([new TopicSpecification { Name = "orders", NumPartitions = 4, ReplicationFactor = 2 }]);
                    return true;
                }
                catch (CreateTopicsException e) when (e.Results.TrueForAll(r => r.Error.Code == ErrorCode.TopicAlreadyExists))
                {
                    return true;
                }
                catch (KafkaException)
                {
                    return false;
                }
            }, Bound, ct), first.Dump() + second.Dump());

            Assert.True(await ClientDrive.UntilAsync(() => Task.FromResult(
                admin.GetMetadata("orders", TimeSpan.FromSeconds(10)).Topics[0].Partitions is { Count: 4 } partitions
                && partitions.TrueForAll(p => p.InSyncReplicas.Length == 2)), Bound, ct), first.Dump() + second.Dump());
        }

        using (var producer = new ProducerBuilder<string, string>(
            Config(new ProducerConfig { TransactionalId = "tx", Acks = Acks.All }, brokers)).Build())
        {
            producer.InitTransactions(Bound);
            producer.BeginTransaction();
            await Task.WhenAll(Enumerable.Range(0, 4).Select(p => producer.ProduceAsync(
                new TopicPartition("orders", p), new Message<string, string> { Key = "k", Value = $"{p}" }, ct)));
            producer.CommitTransaction(Bound);
        }

        // Committed records are read once the markers are in every partition.
        using var consumer = new ConsumerBuilder<string, string>(Config(new ConsumerConfig
        {
            GroupId = "readers", IsolationLevel = IsolationLevel.ReadCommitted, AutoOffsetReset = AutoOffsetReset.Earliest,
        }, brokers)).Build();
        consumer.Subscribe("orders");
        var read = new List<string>();
        Assert.True(await ClientDrive.UntilAsync(() =>
        {
            if (consumer.Consume(TimeSpan.FromMilliseconds(500)) is { } record)
                read.Add(record.Message.Value);
            return Task.FromResult(read.Count == 4);
        }, Bound, ct), $"read {read.Count} of 4\n{first.Dump()}{second.Dump()}");
        Assert.Equal(["0", "1", "2", "3"], read.Order(StringComparer.Ordinal));
        consumer.Close();

        // A native client knows one broker and signs in to the others as it reaches their partitions.
        await using var native = new SurgewaveNativeClient(first.BootstrapServers) { Sasl = SaslOptions.From("PLAIN", "admin", "secret") };
        await native.ConnectAsync(ct);
        for (var partition = 0; partition < 4; partition++)
            await native.Messaging.SendAsync("orders", partition, "k", "v", ct);
    }

    private static T Config<T>(T config, BrokerProcess[] brokers) where T : ClientConfig
    {
        config.BootstrapServers = string.Join(",", brokers.Select(b => b.BootstrapServers));
        config.SecurityProtocol = SecurityProtocol.SaslPlaintext;
        config.SaslMechanism = Confluent.Kafka.SaslMechanism.Plain;
        config.SaslUsername = "admin";
        config.SaslPassword = "secret";
        return config;
    }

    private string NewDir()
    {
        var dir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        _dirs.Add(dir);
        return dir;
    }

    public void Dispose() => _dirs.ForEach(BrokerProcess.TryDelete);
}
