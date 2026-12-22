using System.Buffers.Binary;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>
/// An embedded broker of a quorum of several lets clients in once it has caught up with the metadata log (#318), and
/// knows its controller by then (#296). Until a majority runs its port is bound and a client that connects waits.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class EmbeddedClusterListenerTests : IAsyncDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "surgewave-runtime-listener-" + Guid.NewGuid().ToString("N"));
    private readonly int[] _ports = TestPorts.Reserve(4);
    private readonly List<SurgewaveRuntime> _brokers = [];

    [Fact]
    public async Task AClientOfABrokerWithoutAQuorumIsAnsweredOnceTheQuorumRuns()
    {
        var ct = TestContext.Current.CancellationToken;
        var first = await StartAsync(1, ct);

        // Bound, so the port is this broker's and the connection is made; but the request is not answered.
        using var client = new TcpClient();
        await client.ConnectAsync("127.0.0.1", _ports[0], ct);
        var stream = client.GetStream();
        await stream.WriteAsync(ApiVersionsRequest(correlationId: 7), ct);
        var answer = ReadCorrelationIdAsync(stream, ct);

        await Assert.ThrowsAsync<TimeoutException>(() => answer.WaitAsync(TimeSpan.FromMilliseconds(500), ct));
        Assert.False(first.WaitForMetadataCaughtUpAsync(ct).IsCompleted);

        var second = await StartAsync(2, ct);

        Assert.Equal(7, await answer.WaitAsync(TimeSpan.FromSeconds(60), ct));

        // Whoever answers a client knows the controller.
        Assert.True(first.ClusterState!.ControllerId > 0);
        await Task.WhenAll(first.WaitForMetadataCaughtUpAsync(ct), second.WaitForMetadataCaughtUpAsync(ct));
        Assert.Equal(first.ClusterState.ControllerId, second.ClusterState!.ControllerId);
    }

    [Fact]
    public async Task ABrokerThatNeverFoundItsQuorumStops()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = await StartAsync(1, ct);
        var ready = broker.WaitForMetadataCaughtUpAsync(ct);

        await broker.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30), ct);

        await Assert.ThrowsAnyAsync<Exception>(() => ready.WaitAsync(TimeSpan.FromSeconds(30), ct));
        using var listener = new TcpListener(System.Net.IPAddress.Loopback, _ports[0]);
        listener.Start();
    }

    private async Task<SurgewaveRuntime> StartAsync(int id, CancellationToken ct)
    {
        var other = 3 - id;
        var broker = await SurgewaveRuntime.CreateBuilder()
            .WithBrokerId(id)
            .WithHost("127.0.0.1")
            .WithPort(_ports[id - 1])
            .WithReplicationPort(_ports[id + 1])
            .WithCluster($"{other}:127.0.0.1:{_ports[other - 1]}:{_ports[other + 1]}")
            .WithControllerQuorum($"1@127.0.0.1:{_ports[2]},2@127.0.0.1:{_ports[3]}")
            .WithDataDirectory(Path.Combine(_root, id.ToString(System.Globalization.CultureInfo.InvariantCulture)))
            .WithStorageEngine(StorageEngines.Memory)
            .WithShutdownTimeout(2)
            .Build()
            .StartAsync(ct);
        _brokers.Add(broker);
        return broker;
    }

    // ApiVersions v0: key, version, correlation id, no client id, no body.
    private static byte[] ApiVersionsRequest(int correlationId)
    {
        var request = new byte[14];
        BinaryPrimitives.WriteInt32BigEndian(request, 10);
        BinaryPrimitives.WriteInt16BigEndian(request.AsSpan(4), 18);
        BinaryPrimitives.WriteInt32BigEndian(request.AsSpan(8), correlationId);
        BinaryPrimitives.WriteInt16BigEndian(request.AsSpan(12), -1);
        return request;
    }

    private static async Task<int> ReadCorrelationIdAsync(NetworkStream stream, CancellationToken ct)
    {
        var header = new byte[8];
        await stream.ReadExactlyAsync(header, ct);
        return BinaryPrimitives.ReadInt32BigEndian(header.AsSpan(4));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var broker in _brokers)
            await broker.DisposeAsync();
        try { if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true); }
        catch (IOException) { /* a file still held is not a failure */ }
    }
}
