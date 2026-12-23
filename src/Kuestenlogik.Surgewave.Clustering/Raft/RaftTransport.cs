using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Text;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Transport for Raft RPC messages. Rides on top of <see cref="IPeerTransport"/>
/// so the underlying bytes can flow over TCP or QUIC (or any future transport)
/// depending on <see cref="ClusteringConfig.InterBrokerTransport"/>.
/// </summary>
public sealed partial class RaftTransport : IRaftTransport, IAsyncDisposable
{
    private const short RequestVoteApiKey = 101;
    private const short AppendEntriesApiKey = 102;
    private const short PreVoteApiKey = 104; // After MetadataUpdate (103)
    internal const short InstallSnapshotApiKey = 105;

    private readonly ILogger<RaftTransport> _logger;
    private readonly ClusterState _clusterState;
    private readonly ClusteringConfig _config;
    private readonly IPeerTransport _peerTransport;
    private readonly ConcurrentDictionary<int, IPeerConnection> _connections = new();
    private int _correlationId;

    // The voter set of the node's log (#356); names nothing until the node has said where to read it.
    private Func<RaftConfiguration?> _votersOfLog = static () => null;

    // The endpoint a peer did not answer at last. It is dialled after the peer's other one, where it has two.
    private readonly ConcurrentDictionary<int, (string Host, int Port)> _unanswered = new();

    // Where each connection in use leads, to know which endpoint a request on it failed at.
    private readonly ConcurrentDictionary<int, (string Host, int Port)> _connectedTo = new();

    // An answer is 13 or 21 bytes; anything far from that is a stream out of step, not an answer to allocate for.
    private const int MaxResponseBytes = 1024;

    /// <summary>Creates the transport that reaches the other nodes over the given peer transport.</summary>
    public RaftTransport(
        ILogger<RaftTransport> logger,
        ClusterState clusterState,
        ClusteringConfig config,
        IPeerTransport peerTransport)
    {
        _logger = logger;
        _clusterState = clusterState;
        _config = config;
        _peerTransport = peerTransport;
    }

    /// <inheritdoc/>
    public void UseVoters(Func<RaftConfiguration?> votersOfLog)
    {
        ArgumentNullException.ThrowIfNull(votersOfLog);
        _votersOfLog = votersOfLog;
    }

    /// <summary>The nodes there is an endpoint for: the brokers of the cluster and the voters the log names one for.</summary>
    public IReadOnlyList<int> GetPeerIds()
    {
        var peers = _clusterState.Brokers.Keys.Where(id => id != _config.BrokerId).ToList();
        if (_votersOfLog() is { } voters)
        {
            foreach (var voter in voters.Voters)
            {
                if (voter.NodeId != _config.BrokerId && !peers.Contains(voter.NodeId) && ReplicationOf(voter) is not null)
                    peers.Add(voter.NodeId);
            }
        }

        return peers;
    }

    private static (string Host, int Port)? ReplicationOf(RaftVoter voter)
    {
        foreach (var listener in voter.Listeners)
        {
            if (listener.Name == OwnVoterEntry.ReplicationListener)
                return (listener.Host, listener.Port);
        }

        return null;
    }

    /// <summary>
    /// Where <paramref name="peerId"/> may be reached, in the order to try: the replication endpoint of its entry in
    /// the voter set, then the one its broker registered with (#356).
    /// </summary>
    /// <remarks>
    /// The voter set is what decides about the log, so what it says of a voter's place comes first. The registered
    /// endpoint stands in where it says nothing — the voters of the configuration, an observer — and behind it where
    /// the two differ: a voter that moved has registered from its new place before a leader could write that into
    /// its entry, and where several moved at once there is no leader to write anything until they reach each other.
    /// An endpoint that was not answered at goes behind the other, so that a peer whose old place accepts connections
    /// and answers nothing is not asked there over and over.
    /// </remarks>
    internal IReadOnlyList<(string Host, int Port)> EndpointsOf(int peerId)
    {
        var endpoints = new List<(string Host, int Port)>(2);
        if (_votersOfLog()?.Voters.FirstOrDefault(v => v.NodeId == peerId) is { } voter && ReplicationOf(voter) is { } named)
            endpoints.Add(named);
        if (_clusterState.Brokers.TryGetValue(peerId, out var broker) && !endpoints.Contains((broker.Host, broker.ReplicationPort)))
            endpoints.Add((broker.Host, broker.ReplicationPort));

        if (endpoints.Count == 2 && _unanswered.TryGetValue(peerId, out var last) && endpoints[0] == last)
            endpoints.Reverse();
        return endpoints;
    }

    /// <inheritdoc/>
    public async Task<bool> IsPeerReachableAsync(int peerId, CancellationToken ct)
    {
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(500); // Quick check, 500ms timeout

            var connection = await GetOrCreateConnectionAsync(peerId, cts.Token);
            return connection?.IsConnected == true;
        }
        catch
        {
            return false;
        }
    }

    /// <inheritdoc/>
    public Task<PreVoteResponse> SendPreVoteAsync(int peerId, PreVoteRequest request, CancellationToken ct) =>
        SendAsync(peerId, "PreVote", id => SerializePreVote(peerId, request, id), ParsePreVoteResponse, ct);

    /// <inheritdoc/>
    public Task<RequestVoteResponse> SendRequestVoteAsync(int peerId, RequestVoteRequest request, CancellationToken ct) =>
        SendAsync(peerId, "RequestVote", id => SerializeRequestVote(peerId, request, id), ParseRequestVoteResponse, ct);

    /// <inheritdoc/>
    public Task<AppendEntriesResponse> SendAppendEntriesAsync(int peerId, AppendEntriesRequest request, CancellationToken ct) =>
        SendAsync(peerId, "AppendEntries", id => SerializeAppendEntries(peerId, request, id), ParseAppendEntriesResponse, ct);

    /// <inheritdoc/>
    public Task<InstallSnapshotResponse> SendInstallSnapshotAsync(int peerId, InstallSnapshotRequest request, CancellationToken ct) =>
        SendAsync(peerId, "InstallSnapshot", id => SerializeInstallSnapshot(peerId, request, id), ParseInstallSnapshotResponse, ct);

    /// <summary>
    /// Sends one request and returns its answer, in up to three attempts, each on a connection that carries nothing
    /// of an earlier request.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A TCP connection carries one request after the other and the answers in that order, so a request that was
    /// written and not answered — the caller cancelled, the attempt ran out of time, the read failed — leaves an
    /// answer on it that nobody waits for. The connection used to stay in place when the caller cancelled and when
    /// the last attempt failed, and the next request on it read that answer as its own (#275): a pre-vote granted for
    /// one term as the vote of another, the two having the same layout, or the match index of an AppendEntries sent
    /// earlier. A connection is now dropped with the request that was abandoned on it, however the request ended,
    /// and the next one connects anew.
    /// </para>
    /// <para>
    /// The answer names the request it answers: the peer returns the correlation id it was sent, and an answer with
    /// another one is not taken. With the connection dropped as above that does not happen between two brokers of
    /// this version; it is the check that says so if the pairing breaks some other way, instead of a wrong vote.
    /// </para>
    /// </remarks>
    private async Task<TResponse> SendAsync<TResponse>(
        int peerId, string rpc, Func<int, byte[]> serialize, Func<byte[], TResponse> parse, CancellationToken ct)
    {
        const int maxRetries = 3;
        var delayMs = RetryHelper.DefaultInitialDelayMs;

        for (var attempt = 1; ; attempt++)
        {
            IPeerConnection? connection = null;
            var written = false;
            try
            {
                connection = await GetOrCreateConnectionAsync(peerId, ct);
                if (connection == null)
                {
                    if (attempt < maxRetries)
                    {
                        await Task.Delay(delayMs, ct);
                        delayMs *= 2;
                        continue;
                    }
                    throw new RaftTransportException($"Cannot connect to peer {peerId}");
                }

                var correlationId = Interlocked.Increment(ref _correlationId);
                var requestBytes = serialize(correlationId);

                // AcquireStreamAsync: QUIC opens a fresh bidi stream per RPC
                // (independent flow control, no head-of-line blocking); TCP
                // holds a connection-level lock and reuses the single stream.
                await using var lease = await connection.AcquireStreamAsync(ct);
                var stream = lease.Stream;

                using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                cts.CancelAfter(_config.RaftRequestTimeoutMs);

                written = true;
                await stream.WriteAsync(requestBytes, cts.Token);
                await stream.FlushAsync(cts.Token);

                var body = await ReadResponseAsync(stream, cts.Token);
                var answered = BinaryPrimitives.ReadInt32BigEndian(body);
                if (answered != correlationId)
                {
                    throw new RaftTransportException(
                        $"Peer {peerId} answered request {answered} where {rpc} request {correlationId} was asked");
                }

                _unanswered.TryRemove(peerId, out _);
                return parse(body);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // A caller that gave up before anything was written leaves the connection as it found it.
                if (written)
                    await DropConnectionAsync(peerId, connection);
                throw;
            }
            catch (Exception ex)
            {
                if (connection is not null && _connectedTo.TryGetValue(peerId, out var asked))
                    _unanswered[peerId] = asked;
                await DropConnectionAsync(peerId, connection);
                if (attempt >= maxRetries)
                    throw;

                LogRequestRetry(rpc, peerId, attempt, ex);
                await Task.Delay(delayMs, ct);
                delayMs *= 2;
            }
        }
    }

    private async Task<IPeerConnection?> GetOrCreateConnectionAsync(int peerId, CancellationToken ct)
    {
        if (_connections.TryGetValue(peerId, out var existing) && existing.IsConnected)
            return existing;

        // The PEER's replication port, not this node's. Dialling _config.ReplicationPort sent
        // every Raft RPC to ourselves whenever the peer was on the same host — so each node
        // answered its own RequestVote, voted for itself and became leader, and a three-broker
        // cluster produced three leaders in the same term (#176).
        //
        // Invisible until now: Raft was off by default and the push path used a different
        // client with the correct port, and a single-node quorum never dials anyone.
        foreach (var (host, port) in EndpointsOf(peerId))
        {
            if (await ConnectAsync(peerId, host, port, ct) is { } connection)
                return connection;
            if (ct.IsCancellationRequested)
                return null;
            _unanswered[peerId] = (host, port);
        }

        return null;
    }

    private async Task<IPeerConnection?> ConnectAsync(int peerId, string host, int port, CancellationToken ct)
    {
        IPeerConnection? connection = null;
        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(_config.RaftConnectTimeoutMs);

            connection = await _peerTransport.ConnectAsync(host, port, cts.Token);

            // Of two that connected at the same time one connection is kept. An entry that is dead is none to keep: it
            // was handed out here, and the request it was handed out for failed (#278).
            while (!_connections.TryAdd(peerId, connection))
            {
                if (!_connections.TryGetValue(peerId, out var known))
                    continue;
                if (known.IsConnected)
                {
                    await connection.DisposeAsync();
                    return known;
                }

                await DropConnectionAsync(peerId, known);
            }

            _connectedTo[peerId] = (host, port);
            LogConnectedToPeer(peerId, host, port);
            var result = connection;
            connection = null; // ownership transferred to _connections
            return result;
        }
        catch (Exception ex)
        {
            LogConnectionFailed(peerId, ex);
            if (connection is not null)
            {
                try { await connection.DisposeAsync(); } catch { /* best-effort */ }
            }
            return null;
        }
    }

    private static byte[] SerializePreVote(int peerId, PreVoteRequest request, int correlationId)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);

        // Reserve space for size
        writer.Write(0);

        // API Key
        writer.Write(BinaryPrimitives.ReverseEndianness(PreVoteApiKey));

        // API Version
        writer.Write(BinaryPrimitives.ReverseEndianness((short)0));

        // Correlation ID
        writer.Write(BinaryPrimitives.ReverseEndianness(correlationId));

        // Client ID (null)
        writer.Write(BinaryPrimitives.ReverseEndianness((short)-1));

        // Request fields (same as RequestVote but using ProposedTerm)
        writer.Write(BinaryPrimitives.ReverseEndianness(request.ProposedTerm));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.CandidateId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastLogIndex));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastLogTerm));
        WriteClusterId(writer, request.ClusterId);
        WriteReceiver(writer, peerId);

        var bytes = ms.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(0, 4), bytes.Length - 4);

        return bytes;
    }

    // The node a request is for, last in it (#356): an endpoint may have passed to another node since it was written
    // down, and the answer of that one is not the peer's. A broker of a version before leaves the field unread.
    private static void WriteReceiver(BinaryWriter writer, int peerId)
        => writer.Write(BinaryPrimitives.ReverseEndianness(peerId));

    private static byte[] SerializeRequestVote(int peerId, RequestVoteRequest request, int correlationId)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);

        // Reserve space for size
        writer.Write(0);

        // API Key
        writer.Write(BinaryPrimitives.ReverseEndianness(RequestVoteApiKey));

        // API Version
        writer.Write(BinaryPrimitives.ReverseEndianness((short)0));

        // Correlation ID
        writer.Write(BinaryPrimitives.ReverseEndianness(correlationId));

        // Client ID (null)
        writer.Write(BinaryPrimitives.ReverseEndianness((short)-1));

        // Request fields
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Term));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.CandidateId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastLogIndex));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastLogTerm));
        WriteClusterId(writer, request.ClusterId);
        WriteReceiver(writer, peerId);

        var bytes = ms.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(0, 4), bytes.Length - 4);

        return bytes;
    }

    // Last in the request (#245): a broker of a version before it reads the fields it knows and leaves the rest.
    private static void WriteClusterId(BinaryWriter writer, string? clusterId)
    {
        if (clusterId is null)
        {
            writer.Write(BinaryPrimitives.ReverseEndianness((short)-1));
            return;
        }

        var bytes = Encoding.UTF8.GetBytes(clusterId);
        writer.Write(BinaryPrimitives.ReverseEndianness((short)bytes.Length));
        writer.Write(bytes);
    }

    private static byte[] SerializeAppendEntries(int peerId, AppendEntriesRequest request, int correlationId)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);

        // Reserve space for size
        writer.Write(0);

        // API Key
        writer.Write(BinaryPrimitives.ReverseEndianness(AppendEntriesApiKey));

        // API Version
        writer.Write(BinaryPrimitives.ReverseEndianness((short)0));

        // Correlation ID
        writer.Write(BinaryPrimitives.ReverseEndianness(correlationId));

        // Client ID (null)
        writer.Write(BinaryPrimitives.ReverseEndianness((short)-1));

        // Request fields
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Term));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LeaderId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.PrevLogIndex));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.PrevLogTerm));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LeaderCommit));

        // Entries
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Entries.Length));
        foreach (var entry in request.Entries)
        {
            writer.Write(BinaryPrimitives.ReverseEndianness(entry.Term));
            writer.Write(BinaryPrimitives.ReverseEndianness(entry.Index));
            writer.Write(BinaryPrimitives.ReverseEndianness((int)entry.CommandType));
            writer.Write(BinaryPrimitives.ReverseEndianness(entry.Timestamp));
            writer.Write(BinaryPrimitives.ReverseEndianness(entry.Data.Length));
            writer.Write(entry.Data);
        }
        WriteReceiver(writer, peerId);

        var bytes = ms.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(0, 4), bytes.Length - 4);

        return bytes;
    }

    private static byte[] SerializeInstallSnapshot(int peerId, InstallSnapshotRequest request, int correlationId)
    {
        using var ms = new MemoryStream();
        using var writer = new BinaryWriter(ms);

        // Reserve space for size
        writer.Write(0);

        writer.Write(BinaryPrimitives.ReverseEndianness(InstallSnapshotApiKey));
        writer.Write(BinaryPrimitives.ReverseEndianness((short)0)); // API Version
        writer.Write(BinaryPrimitives.ReverseEndianness(correlationId));
        writer.Write(BinaryPrimitives.ReverseEndianness((short)-1)); // Client ID (null)

        writer.Write(BinaryPrimitives.ReverseEndianness(request.Term));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LeaderId));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastIndex));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.LastTerm));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.VotersIndex));

        // The voters as the log's entry has them; -1 for none.
        var voters = request.Voters is null ? null : VoterSetEntry.Encode(request.Voters);
        writer.Write(BinaryPrimitives.ReverseEndianness(voters?.Length ?? -1));
        if (voters is not null)
            writer.Write(voters);

        writer.Write(BinaryPrimitives.ReverseEndianness(request.TotalLength));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Position));
        writer.Write(BinaryPrimitives.ReverseEndianness(request.Data.Length));
        writer.Write(request.Data.Span);
        writer.Write(BinaryPrimitives.ReverseEndianness(peerId));

        var bytes = ms.ToArray();
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(0, 4), bytes.Length - 4);
        return bytes;
    }

    // One answer frame: the correlation id of the request it answers, then the answer.
    private static async Task<byte[]> ReadResponseAsync(Stream stream, CancellationToken ct)
    {
        var sizeBuffer = new byte[4];
        await stream.ReadExactlyAsync(sizeBuffer, ct);
        var size = BinaryPrimitives.ReadInt32BigEndian(sizeBuffer);
        if (size < 4 || size > MaxResponseBytes)
            throw new RaftTransportException($"A Raft answer of {size} bytes is not one");

        var body = new byte[size];
        await stream.ReadExactlyAsync(body, ct);
        return body;
    }

    private static PreVoteResponse ParsePreVoteResponse(byte[] body)
    {
        var offset = 4; // The correlation id, checked by the caller
        var term = BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(offset, 4));
        offset += 4;
        var voteGranted = body[offset] != 0;

        return new PreVoteResponse(term, voteGranted);
    }

    private static RequestVoteResponse ParseRequestVoteResponse(byte[] body)
    {
        var offset = 4; // The correlation id, checked by the caller
        var term = BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(offset, 4));
        offset += 4;
        var voteGranted = body[offset] != 0;

        return new RequestVoteResponse(term, voteGranted);
    }

    private static AppendEntriesResponse ParseAppendEntriesResponse(byte[] body)
    {
        var offset = 4; // The correlation id, checked by the caller
        var term = BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(offset, 4));
        offset += 4;
        var success = body[offset] != 0;
        offset += 1;
        var matchIndex = BinaryPrimitives.ReadInt64BigEndian(body.AsSpan(offset, 8));

        return new AppendEntriesResponse(term, success, matchIndex);
    }

    private static InstallSnapshotResponse ParseInstallSnapshotResponse(byte[] body) => new(
        BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(4)),
        BinaryPrimitives.ReadInt32BigEndian(body.AsSpan(8)));

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        // Whoever removes a connection closes it; see DropConnectionAsync.
        foreach (var entry in _connections)
        {
            if (!_connections.TryRemove(entry))
                continue;
            try { await entry.Value.DisposeAsync(); } catch { /* best-effort */ }
        }
    }

    // Takes the connection a request was abandoned on out of use and closes it. Whoever removes it closes it: a
    // request that waited for its turn on the same connection fails on it and closes nothing a second time.
    private async Task DropConnectionAsync(int peerId, IPeerConnection? connection)
    {
        if (connection is null || !_connections.TryRemove(new KeyValuePair<int, IPeerConnection>(peerId, connection)))
            return;

        try
        {
            await connection.DisposeAsync();
        }
        catch (Exception ex)
        {
            LogConnectionCloseFailed(peerId, ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Connected to peer {PeerId} at {Host}:{Port}")]
    private partial void LogConnectedToPeer(int peerId, string host, int port);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Failed to connect to peer {PeerId}")]
    private partial void LogConnectionFailed(int peerId, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Rpc} to peer {PeerId} failed on attempt {Attempt}, retrying")]
    private partial void LogRequestRetry(string rpc, int peerId, int attempt, Exception ex);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Closing the connection to peer {PeerId} failed")]
    private partial void LogConnectionCloseFailed(int peerId, Exception ex);
}

/// <summary>
/// Exception thrown when Raft transport fails.
/// </summary>
public sealed class RaftTransportException : Exception
{
    /// <summary>Creates a new <see cref="RaftTransportException"/> with its default message.</summary>
    public RaftTransportException() { }

    /// <summary>Creates a new <see cref="RaftTransportException"/> with the given message.</summary>
    public RaftTransportException(string message) : base(message) { }

    /// <summary>
    /// Creates a new <see cref="RaftTransportException"/> with the given message and its cause.
    /// </summary>
    public RaftTransportException(string message, Exception innerException) : base(message, innerException) { }
}
