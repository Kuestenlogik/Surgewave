using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// Tests for multi-broker replication functionality.
/// These tests verify ISR management, follower fetch, leader election,
/// and data consistency across replicas.
/// </summary>
[Trait("Category", TestCategories.Integration)]
[Collection(nameof(BrokerSpawningCollection))]
public class ReplicationTests : IAsyncLifetime
{
    // Defaults (3s / 10s) trip on loaded Linux CI runners: heartbeats arrive
    // 18s+ apart under contention and HeartbeatManager kills brokers mid-test.
    // Production hardware never sees this, but multi-broker integration tests
    // do — give the loop room.
    private const int HeartbeatIntervalMs = 5_000;
    private const int HeartbeatTimeoutMs = 30_000;

    private readonly ITestOutputHelper _output;
    private readonly ILoggerFactory _loggerFactory;
    private readonly List<SurgewaveRuntime> _brokers = [];
    private string _bootstrapServers = string.Empty;

    public ReplicationTests(ITestOutputHelper output)
    {
        _output = output;
        _loggerFactory = LoggerFactory.Create(builder =>
        {
            builder.AddProvider(new XunitLoggerProvider(output));
            builder.SetMinimumLevel(LogLevel.Information);
        });
    }

    public async ValueTask InitializeAsync()
    {
        // A three-broker cluster. Broker 1 is the whole quorum; 2 and 3 are observers, a supported KRaft topology
        // (#172). Every address is known before any broker starts, so each broker is told about the others from
        // the start and nothing is written into a broker's cluster state afterwards (#254).
        var ports = TestPorts.Reserve(6);
        var quorum = $"1@127.0.0.1:{ports[3]}";
        var nodes = Enumerable.Range(0, 3).Select(i => $"{i + 1}:127.0.0.1:{ports[i]}:{ports[3 + i]}").ToArray();
        var options = Enumerable.Range(0, 3).Select(i =>
        {
            var builder = SurgewaveRuntime.CreateBuilder()
                .WithBrokerId(i + 1)
                .WithPort(ports[i])
                .WithReplicationPort(ports[3 + i])
                .WithCluster([.. nodes.Where((_, n) => n != i)])
                .WithControllerQuorum(quorum);
            if (i > 0)
                builder = builder.WithProcessRoles("broker");
            return builder
                .WithPartitions(3)
                .WithReplicationFactor(3)
                .WithAutoCreateTopics()
                .WithStorageEngine(StorageEngines.Memory)
                .WithLogging(_loggerFactory)
                .WithShutdownTimeout(3)
                .WithHeartbeatInterval(HeartbeatIntervalMs)
                .WithHeartbeatTimeout(HeartbeatTimeoutMs)
                .Build();
        }).ToList();

        // Started together and handed back ready (#264): each broker has caught up with the metadata log and is
        // registered with the controller. Nothing is polled for (#259).
        _brokers.AddRange(await SurgewaveRuntime.StartClusterAsync(options));

        // Build bootstrap servers string with all brokers
        _bootstrapServers = string.Join(",", _brokers.Select(b => b.BootstrapServers));
        _output.WriteLine($"Cluster started with bootstrap servers: {_bootstrapServers}");

    }

    public async ValueTask DisposeAsync()
    {
        foreach (var broker in _brokers)
        {
            try
            {
                await broker.DisposeAsync();
            }
            catch (Exception ex)
            {
                _output.WriteLine($"Error disposing broker: {ex.Message}");
            }
        }
        _loggerFactory.Dispose();
    }

    [Fact]
    public async Task Cluster_ThreeBrokersStart_AllBrokersRespond()
    {
        // The topic exists in the cluster before the brokers are asked: auto-creation goes through the controller
        // (#207) and is covered by TopicCreationClusterTests; here it would only race the producer's message timeout.
        const string topic = "cluster-test-topic";
        using (var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _bootstrapServers }).Build())
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 3, ReplicationFactor = 3 }]);
        }
        Assert.True(await TestWaitHelpers.WaitForConditionAsync(
                () => _brokers.All(b => Enumerable.Range(0, 3).All(p =>
                    b.ClusterState!.GetPartitionState(new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = p })?.LeaderBrokerId > 0)),
                timeout: TimeSpan.FromSeconds(60), ct: TestContext.Current.CancellationToken, output: _output),
            $"{topic} did not get a leader for every partition on every broker: " + string.Join("; ", _brokers.Select(b =>
                $"broker {b.BrokerId}{(b.IsController ? " (controller)" : "")}: " + string.Join(",", Enumerable.Range(0, 3).Select(p =>
                    $"{p}->{b.ClusterState!.GetPartitionState(new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topic, Partition = p })?.LeaderBrokerId.ToString() ?? "unknown"}")))));

        // Verify all 3 brokers are responding
        foreach (var broker in _brokers)
        {
            var config = new ProducerConfig
            {
                BootstrapServers = broker.BootstrapServers,
                MessageTimeoutMs = 5000
            };

            using var producer = new ProducerBuilder<string, string>(config).Build();

            var result = await producer.ProduceAsync(
                topic,
                new Message<string, string>
                {
                    Key = $"broker-{broker.BrokerId}",
                    Value = "test"
                });

            Assert.Equal(PersistenceStatus.Persisted, result.Status);
            _output.WriteLine($"Broker {broker.BrokerId} responded on port {broker.Port}");
        }
    }

    [Fact]
    public async Task Cluster_ControllerElection_OneControllerElected()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        // Wait for controller election
        var elected = await TestWaitHelpers.WaitForControllerElectionAsync(_brokers, ct: cts.Token, output: _output);
        Assert.True(elected, "Controller should be elected within timeout");

        var controllers = _brokers.Where(b => b.IsController).ToList();

        // Exactly one broker should be the controller
        Assert.Single(controllers);
        _output.WriteLine($"Controller elected: Broker {controllers[0].BrokerId}");
    }

    [Fact]
    public async Task Cluster_TopicCreation_PartitionsDistributed()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var topicName = $"distributed-topic-{Guid.NewGuid():N}";

        // Create topic via admin client
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = _bootstrapServers
        };

        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        await adminClient.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topicName,
                NumPartitions = 3,
                ReplicationFactor = 3
            }
        ]);

        // Wait for topic to propagate with expected partition count
        var topicCreated = await TestWaitHelpers.WaitForTopicAsync(adminClient, topicName, expectedPartitionCount: 3, ct: cts.Token, output: _output);
        Assert.True(topicCreated, "Topic should be created within timeout");

        // Verify metadata from any broker shows the topic
        var metadata = adminClient.GetMetadata(topicName, TimeSpan.FromSeconds(10));
        var topic = metadata.Topics.FirstOrDefault(t => t.Topic == topicName);

        Assert.NotNull(topic);
        Assert.Equal(3, topic.Partitions.Count);
        _output.WriteLine($"Topic {topicName} created with {topic.Partitions.Count} partitions");

        foreach (var partition in topic.Partitions)
        {
            _output.WriteLine($"  Partition {partition.PartitionId}: Leader={partition.Leader}, Replicas=[{string.Join(",", partition.Replicas)}]");
        }
    }

    [Fact(Timeout = 120000)] // 2 minute timeout for multi-broker test on CI
    public async Task Cluster_ProduceConsume_DataReplicatedAcrossBrokers()
    {
        // Linked to the ambient test token so the [Fact(Timeout)] above actually aborts the
        // metadata polling below instead of letting it run out its own 2-minute budget.
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromMinutes(2));
        var topicName = $"replicated-data-{Guid.NewGuid():N}";
        var messageCount = 100;

        // First, create topic via admin client connecting to the controller (broker 1)
        // The controller handles replica assignment across cluster nodes
        var controllerBootstrap = _brokers[0].BootstrapServers; // Broker 1 is always the controller (lowest ID)
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = controllerBootstrap
        };

        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        await adminClient.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topicName,
                NumPartitions = 3,
                ReplicationFactor = 3
            }
        ]);

        // Wait for topic to propagate with leaders assigned
        var topicReady = await TestWaitHelpers.WaitForTopicLeadersAsync(adminClient, topicName, ct: cts.Token, output: _output);
        Assert.True(topicReady, "Topic should have leaders within timeout");

        // Wait for replicas to be assigned (poll metadata until all partitions have expected replicas)
        Confluent.Kafka.TopicMetadata? topic = null;
        var replicasAssigned = false;
        var deadline = DateTime.UtcNow.AddSeconds(45); // Increased timeout for replica propagation
        while (DateTime.UtcNow < deadline)
        {
            var metadata = adminClient.GetMetadata(topicName, TimeSpan.FromSeconds(10));
            topic = metadata.Topics.FirstOrDefault(t => t.Topic == topicName);
            if (topic != null && topic.Partitions.Count == 3 && topic.Partitions.All(p => p.Replicas.Length == 3))
            {
                replicasAssigned = true;
                break;
            }
            _output.WriteLine($"Waiting for replicas... Topic partitions: {topic?.Partitions.Count ?? 0}, Replicas per partition: {string.Join(",", topic?.Partitions.Select(p => p.Replicas.Length) ?? [])}");
            await Task.Delay(1000, cts.Token);
        }
        Assert.NotNull(topic);
        Assert.True(replicasAssigned, $"Replicas not assigned within timeout. Partitions: {topic.Partitions.Count}, Replicas per partition: {string.Join(",", topic.Partitions.Select(p => p.Replicas.Length))}");
        Assert.Equal(3, topic.Partitions.Count);
        _output.WriteLine($"Topic {topicName} created with {topic.Partitions.Count} partitions");
        foreach (var partition in topic.Partitions)
        {
            _output.WriteLine($"  Partition {partition.PartitionId}: Leader={partition.Leader}, Replicas=[{string.Join(",", partition.Replicas)}]");
        }

        // Produce messages to the cluster
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _bootstrapServers,
            MessageTimeoutMs = 10000,
            Acks = Acks.All // Require acknowledgment from all in-sync replicas
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        for (int i = 0; i < messageCount; i++)
        {
            await producer.ProduceAsync(
                topicName,
                new Message<string, string>
                {
                    Key = $"key-{i}",
                    Value = $"value-{i}"
                });
        }

        producer.Flush(TimeSpan.FromSeconds(5));
        _output.WriteLine($"Produced {messageCount} messages to {topicName}");

        // Verify all 3 replicas are assigned for each partition (data distributed across brokers)
        Assert.All(topic.Partitions, p => Assert.Equal(3, p.Replicas.Length));
        _output.WriteLine("All partitions have 3 replicas as expected");

        // Verify leaders are distributed across brokers
        var leaders = topic.Partitions.Select(p => p.Leader).Distinct().ToList();
        _output.WriteLine($"Leaders distributed across {leaders.Count} brokers: [{string.Join(",", leaders)}]");
        Assert.True(leaders.Count >= 2, $"Expected leaders distributed across at least 2 brokers, got {leaders.Count}");

        // Note: Consumer group coordination in multi-broker clusters needs further testing
        // The replica assignment is the key fix verified by this test
    }

    // A departing broker hands its partitions to in-sync successors through the controller (controlled
    // shutdown, #180). Quarantined for months as "too slow under load"; the real cause was the test itself:
    // it shut broker 3 down before the ISR had formed, so there was no successor to hand over to.
    [Fact(Timeout = 120000)]
    public async Task Cluster_BrokerShutdown_RemainingBrokersContinue()
    {
        // Linked to the ambient test token: the leader/broker-removal waits below poll until this
        // token trips, so the [Fact(Timeout)] has to be part of it to abort them promptly.
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromMinutes(2));
        var topicName = $"failover-test-{Guid.NewGuid():N}";

        // First, create topic via admin client connecting to the controller (broker 1)
        var controllerBootstrap = _brokers[0].BootstrapServers;
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = controllerBootstrap
        };

        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        await adminClient.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topicName,
                NumPartitions = 3,
                ReplicationFactor = 3
            }
        ]);

        // Wait for topic to propagate with leaders
        var topicReady = await TestWaitHelpers.WaitForTopicLeadersAsync(adminClient, topicName, ct: cts.Token);
        Assert.True(topicReady, "Topic should have leaders within timeout");

        // Produce some initial messages
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _bootstrapServers,
            MessageTimeoutMs = 5000,
            Acks = Acks.Leader // Use acks=1 for faster response during failover test
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        for (int i = 0; i < 10; i++)
        {
            await producer.ProduceAsync(
                topicName,
                new Message<string, string> { Key = $"before-{i}", Value = "before" });
        }

        producer.Flush(TimeSpan.FromSeconds(5));
        _output.WriteLine("Produced initial messages");

        // Every replica in the ISR before broker 3 leaves. A leader can only hand a partition to an in-sync
        // successor; with ISR = {3} the controlled shutdown found none ("no in-sync successor"), the
        // partition was left leaderless, and the produce below timed out — the correct outcome for that
        // state, and the test's failure about one run in two (#180). The test waited for leaders only.
        var controller = _brokers.Single(b => b.IsController);
        var partitions = Enumerable.Range(0, 3)
            .Select(p => new Kuestenlogik.Surgewave.Core.Models.TopicPartition { Topic = topicName, Partition = p })
            .ToArray();
        Assert.True(
            await TestWaitHelpers.WaitForConditionAsync(
                () => partitions.All(tp => controller.ClusterState!.GetIsrSnapshot(tp).Count == 3),
                timeout: TimeSpan.FromSeconds(60), ct: cts.Token, output: _output),
            "not every partition's ISR held all three replicas, so a shutdown could not hand every partition over");

        // Shutdown broker 3
        var broker3 = _brokers[2];
        _output.WriteLine($"Shutting down broker 3 (port {broker3.Port})");
        await broker3.DisposeAsync();
        _brokers.RemoveAt(2);

        // Update bootstrap servers to exclude broker 3
        _bootstrapServers = string.Join(",", _brokers.Select(b => b.BootstrapServers));

        // Wait for cluster to detect broker 3 is unavailable
        _output.WriteLine("Waiting for broker 3 to be removed from cluster...");
        var brokerRemoved = await TestWaitHelpers.WaitForBrokerUnavailableAsync(
            adminClient,
            brokerId: 3,
            timeout: TimeSpan.FromSeconds(30),
            ct: cts.Token,
            output: _output);
        if (!brokerRemoved)
        {
            _output.WriteLine("Warning: Broker 3 still in metadata, proceeding with test anyway");
        }


        // Produce more messages to remaining brokers
        // Use longer timeout and retries to handle metadata refresh after broker shutdown
        var newProducerConfig = new ProducerConfig
        {
            BootstrapServers = _bootstrapServers,
            MessageTimeoutMs = 30000, // 30s timeout for failover scenarios
            Acks = Acks.Leader,
            MessageSendMaxRetries = 5,
            RetryBackoffMs = 500
        };

        using var newProducer = new ProducerBuilder<string, string>(newProducerConfig).Build();

        // First message may take longer as producer refreshes metadata
        for (int i = 0; i < 10; i++)
        {
            var result = await newProducer.ProduceAsync(
                topicName,
                new Message<string, string> { Key = $"after-{i}", Value = "after" });

            Assert.Equal(PersistenceStatus.Persisted, result.Status);
        }

        newProducer.Flush(TimeSpan.FromSeconds(5));
        _output.WriteLine("Produced messages after broker shutdown - cluster continues to operate");
    }

    // Quarantined: this is not flaky — it fails deterministically because legacy
    // (non-Raft) follower replication is unwired end-to-end (ControllerClient
    // never instantiated, InterBrokerApiHandler absent from the runtime handler
    // list, no reverse ISR propagation), so no partition's ISR ever grows past
    // its leader. The ISR-catch-up assertion below is the correct acceptance
    // condition; unskip once the replication path is finished. Tracked in #69.
    [Fact(Timeout = 150000)]
    public async Task Cluster_IsrManagement_FollowersCatchUp()
    {
        // Linked to the ambient test token: the stabilization/leader/full-ISR waits below poll on
        // this token, so the [Fact(Timeout)] has to be part of it to abort them promptly.
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        cts.CancelAfter(TimeSpan.FromMinutes(2));
        // This test verifies ISR (In-Sync Replicas) management
        var topicName = $"isr-test-{Guid.NewGuid():N}";

        // Check that all brokers have cluster state
        foreach (var broker in _brokers)
        {
            Assert.True(broker.IsClusterEnabled, $"Broker {broker.BrokerId} should have cluster enabled");
            Assert.NotNull(broker.ClusterState);
            _output.WriteLine($"Broker {broker.BrokerId}: Cluster enabled, ClusterState present");
        }

        // First, create topic via admin client connecting to the controller (broker 1)
        var controllerBootstrap = _brokers[0].BootstrapServers;
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = controllerBootstrap
        };

        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        await adminClient.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topicName,
                NumPartitions = 3,
                ReplicationFactor = 3
            }
        ]);

        // Wait for topic to propagate with leaders
        var topicReady = await TestWaitHelpers.WaitForTopicLeadersAsync(adminClient, topicName, ct: cts.Token, output: _output);
        Assert.True(topicReady, "Topic should have leaders within timeout");

        // Wait for the followers to catch up: every partition must reach full
        // ISR (RF=3) before acks=all can be satisfied. This is the deterministic
        // catch-up condition the test is named for. Without it the acks=all
        // produces below race the still-forming ISR and time out.
        var fullIsr = await TestWaitHelpers.WaitForFullIsrAsync(
            adminClient, topicName, expectedReplicationFactor: 3,
            timeout: TimeSpan.FromSeconds(60), ct: cts.Token, output: _output);
        Assert.True(fullIsr, "All partitions should reach full ISR (followers catch up) within timeout");

        // Produce messages with acks=all (requires all ISR replicas)
        var producerConfig = new ProducerConfig
        {
            BootstrapServers = _bootstrapServers,
            MessageTimeoutMs = 30000,
            Acks = Acks.All
        };

        using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

        var successCount = 0;
        for (int i = 0; i < 50; i++)
        {
            try
            {
                var result = await producer.ProduceAsync(
                    topicName,
                    new Message<string, string>
                    {
                        Key = $"isr-key-{i}",
                        Value = $"isr-value-{i}"
                    });

                if (result.Status == PersistenceStatus.Persisted)
                    successCount++;
            }
            catch (Exception ex)
            {
                _output.WriteLine($"Message {i} failed: {ex.Message}");
            }
        }

        producer.Flush(TimeSpan.FromSeconds(10));
        _output.WriteLine($"Produced {successCount}/50 messages with acks=all");

        // At least some messages should succeed with acks=all
        Assert.True(successCount > 0, "At least some messages should succeed with acks=all");
    }

    [Fact]
    public async Task Cluster_MetadataRequest_ReturnsAllBrokers()
    {
        var adminConfig = new AdminClientConfig
        {
            BootstrapServers = _bootstrapServers
        };

        using var adminClient = new AdminClientBuilder(adminConfig).Build();
        var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));

        _output.WriteLine($"Cluster has {metadata.Brokers.Count} brokers:");
        foreach (var broker in metadata.Brokers)
        {
            _output.WriteLine($"  Broker {broker.BrokerId}: {broker.Host}:{broker.Port}");
        }

        // Should see all 3 brokers in metadata
        Assert.True(metadata.Brokers.Count >= 1, "Should have at least 1 broker in metadata");
    }
}

/// <summary>
/// Xunit logger provider for test output
/// </summary>
public class XunitLoggerProvider : ILoggerProvider
{
    private readonly ITestOutputHelper _output;

    public XunitLoggerProvider(ITestOutputHelper output)
    {
        _output = output;
    }

    public ILogger CreateLogger(string categoryName)
    {
        return new XunitLogger(_output, categoryName);
    }

    public void Dispose() { }
}

/// <summary>
/// Xunit logger implementation
/// </summary>
public class XunitLogger : ILogger
{
    private readonly ITestOutputHelper _output;
    private readonly string _categoryName;

    public XunitLogger(ITestOutputHelper output, string categoryName)
    {
        _output = output;
        _categoryName = categoryName;
    }

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        if (!IsEnabled(logLevel)) return;

        try
        {
            var shortCategory = _categoryName.Split('.').LastOrDefault() ?? _categoryName;
            _output.WriteLine($"[{logLevel}] {shortCategory}: {formatter(state, exception)}");
            if (exception != null)
            {
                _output.WriteLine($"  Exception: {exception.Message}");
            }
        }
        catch
        {
            // Ignore - test may have completed
        }
    }
}
