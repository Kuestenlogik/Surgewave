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

    [Fact]
    public async Task AVoterIsDialledWhereTheVoterSetNamesIt()
    {
        // #356. The peer registered at localhost:10092, and its entry says node-2:9002.
        var ct = TestContext.Current.CancellationToken;
        _transport.UseVoters(() => VotersOf(Voter(Peer, "node-2", 9002)));

        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));

        Assert.Equal([("node-2", 9002)], _connections.Dialled);
    }

    [Fact]
    public async Task AVoterThatIsNotAtItsEntryIsDialledWhereItRegistered()
    {
        var ct = TestContext.Current.CancellationToken;
        _transport.UseVoters(() => VotersOf(Voter(Peer, "node-2", 9002)));
        _connections.Refused.Add(("node-2", 9002));

        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));

        // And there first when the connection is lost: it is where the peer answered.
        _connections.Made.Single().IsConnected = false;
        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));
        Assert.Equal([("node-2", 9002), ("localhost", 10092), ("localhost", 10092)], _connections.Dialled);
    }

    [Fact]
    public async Task AVoterWithoutAnEndpointInItsEntryIsDialledWhereItRegistered()
    {
        // The voters of the configuration, as the first change writes them.
        var ct = TestContext.Current.CancellationToken;
        _transport.UseVoters(() => VotersOf(new RaftVoter { NodeId = Peer, DirectoryId = Guid.Empty, Listeners = [] }));

        Assert.True(await _transport.IsPeerReachableAsync(Peer, ct));

        Assert.Equal([("localhost", 10092)], _connections.Dialled);
    }

    [Fact]
    public async Task AVoterTheClusterHasNoBrokerForIsAPeerByItsEntry()
    {
        var ct = TestContext.Current.CancellationToken;
        _transport.UseVoters(() => VotersOf(
            Voter(1, "node-1", 9001), Voter(7, "node-7", 9007), new RaftVoter { NodeId = 8, DirectoryId = Guid.Empty, Listeners = [] }));

        // Not this node itself, nor a voter there is no endpoint for.
        Assert.Equal([Peer, 7], _transport.GetPeerIds().Order());
        Assert.True(await _transport.IsPeerReachableAsync(7, ct));
        Assert.Equal([("node-7", 9007)], _connections.Dialled);
    }

    public ValueTask DisposeAsync() => _transport.DisposeAsync();

    private static RaftVoter Voter(int id, string host, ushort port) => new()
    {
        NodeId = id,
        DirectoryId = Guid.Empty,
        Listeners = [new RaftListener { Name = "REPLICATION", Host = host, Port = port }],
    };

    private static RaftConfiguration VotersOf(params RaftVoter[] voters) => new() { Voters = [.. voters], ConfigurationSequence = 1 };

    private sealed class Connections : IPeerTransport
    {
        public List<Connection> Made { get; } = [];

        public List<(string Host, int Port)> Dialled { get; } = [];

        public HashSet<(string Host, int Port)> Refused { get; } = [];

        public string Name => "test";

        public ValueTask<IPeerConnection> ConnectAsync(string host, int port, CancellationToken cancellationToken = default)
        {
            Dialled.Add((host, port));
            if (Refused.Contains((host, port)))
                throw new IOException("refused");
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
