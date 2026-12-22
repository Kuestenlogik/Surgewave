using System.Net;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// Which connection the Raft transport hands out (#278): never one that is dead, and one of its own per peer.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RaftTransportConnectionTests : IAsyncDisposable
{
    private const int Peer = 2;

    private readonly Connections _connections = new();
    private readonly RaftTransport _transport;

    public RaftTransportConnectionTests()
    {
        var state = new ClusterState();
        state.AddBroker(new BrokerNode { BrokerId = Peer, Host = "localhost", Port = 9092, ReplicationPort = 10092 });
        _transport = new RaftTransport(
            NullLogger<RaftTransport>.Instance, state, new ClusteringConfig { BrokerId = 1 }, _connections);
    }

    [Fact]
    public async Task ADeadConnectionIsReplacedByTheOneMadeInItsPlace()
    {
        // The new connection was thrown away and the dead one handed out, so the request on it failed.
        var ct = TestContext.Current.CancellationToken;
        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));
        var first = Assert.Single(_connections.Made);
        first.IsConnected = false;

        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));
        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));

        Assert.Equal(2, _connections.Made.Count);
        Assert.True(first.Disposed);
        Assert.False(_connections.Made[1].Disposed);
    }

    public ValueTask DisposeAsync() => _transport.DisposeAsync();

    private sealed class Connections : IPeerTransport
    {
        public List<Connection> Made { get; } = [];

        public string Name => "test";

        public ValueTask<IPeerConnection> ConnectAsync(string host, int port, CancellationToken cancellationToken = default)
        {
            var connection = new Connection();
            Made.Add(connection);
            return ValueTask.FromResult<IPeerConnection>(connection);
        }

        public IPeerListener CreateListener(IPEndPoint endpoint) => throw new NotSupportedException();
    }

    private sealed class Connection : IPeerConnection
    {
        public bool Disposed { get; private set; }

        public Stream Stream => Stream.Null;

        public EndPoint? RemoteEndPoint => null;

        public bool IsConnected { get; set; } = true;

        public ValueTask<IPeerStreamLease> AcquireStreamAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public ValueTask<IPeerStreamLease> AcceptInboundStreamAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();

        public ValueTask DisposeAsync()
        {
            Disposed = true;
            IsConnected = false;
            return ValueTask.CompletedTask;
        }
    }
}
