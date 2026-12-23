using System.Buffers;
using System.Buffers.Binary;
using System.Net;
using System.Text;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Accepts and handles replication fetch requests from follower brokers.
/// Listens on a separate port from the client-facing Kafka protocol.
/// Also handles heartbeat messages for broker failure detection and Raft RPCs.
/// </summary>
public sealed partial class ReplicationServer : IAsyncDisposable
{
    private const short HeartbeatApiKey = 100;
    private const short RequestVoteApiKey = 101;
    private const short AppendEntriesApiKey = 102;
    private const short PreVoteApiKey = 104;

    private readonly ILogger<ReplicationServer> _logger;
    private readonly ClusterState _clusterState;
    private readonly LogManager _logManager;
    private readonly ReplicaManager _replicaManager;
    private readonly ClusteringConfig _config;
    private readonly IPeerTransport _peerTransport;
    private HeartbeatManager? _heartbeatManager;
    private RaftNode? _raftNode;
    private NativeInterBrokerServer? _nativeInterBrokerServer;

    private IPeerListener? _listener;
    private CancellationTokenSource? _cts;
    private Task? _acceptTask;

    // The node a request that is not for this one was last for; the log has said so.
    private int _receiverTold = -1;

    /// <summary>
    /// The actual bound endpoint once started — test-only (via InternalsVisibleTo), so a harness can
    /// start the server on an ephemeral port (<c>ReplicationPort = 0</c>) and connect a follower to the
    /// real port. Not part of the public API.
    /// </summary>
    internal IPEndPoint? BoundEndPoint => _listener?.LocalEndPoint;

    /// <summary>Creates the server that other brokers fetch their replicas from.</summary>
    public ReplicationServer(
        ILogger<ReplicationServer> logger,
        ClusterState clusterState,
        LogManager logManager,
        ReplicaManager replicaManager,
        ClusteringConfig config,
        IPeerTransport peerTransport)
    {
        _logger = logger;
        _clusterState = clusterState;
        _logManager = logManager;
        _replicaManager = replicaManager;
        _config = config;
        _peerTransport = peerTransport;
    }

    /// <summary>
    /// Set the heartbeat manager for processing heartbeat requests.
    /// </summary>
    public void SetHeartbeatManager(HeartbeatManager heartbeatManager)
    {
        _heartbeatManager = heartbeatManager;
    }

    /// <summary>
    /// Set the Raft node for processing Raft RPCs.
    /// </summary>
    public void SetRaftNode(RaftNode raftNode)
    {
        _raftNode = raftNode;
    }

    /// <summary>
    /// Set the native inter-broker server (#60 Inc4). When set, frames whose opcode is in the native
    /// SRWV band (<see cref="NativeInterBrokerServer.IsNativeOpcode"/>) are handed off to it instead of
    /// the Family-B replication parser. Legacy peers never emit native opcodes, so the fetch/Raft path
    /// is unchanged.
    /// </summary>
    public void SetNativeInterBrokerServer(NativeInterBrokerServer nativeInterBrokerServer)
    {
        _nativeInterBrokerServer = nativeInterBrokerServer;
    }

    /// <summary>Starts listening on the replication port.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        _listener = _peerTransport.CreateListener(_config.ReplicationListenEndPoint());
        await _listener.StartAsync(_cts.Token);

        _acceptTask = Task.Run(() => AcceptLoopAsync(_cts.Token), _cts.Token);

        LogReplicationServerStarted(_config.ReplicationPort);
    }

    // Set by the first DisposeAsync. The shipped host stops this in its own order and its service provider
    // disposes it again; the second call cancelled a token source the first had disposed, and that
    // ObjectDisposedException ended the broker process with an unhandled exception instead of 0 (#304).
    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        _cts?.Cancel();

        if (_listener is not null)
        {
            await _listener.DisposeAsync();
        }

        if (_acceptTask != null)
        {
            try { await _acceptTask; } catch (OperationCanceledException) { }
        }

        _cts?.Dispose();
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested && _listener != null)
        {
            try
            {
                var connection = await _listener.AcceptAsync(ct);
                _ = HandleReplicaClientAsync(connection, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogAcceptError(ex);
            }
        }
    }

    private async Task HandleReplicaClientAsync(IPeerConnection connection, CancellationToken ct)
    {
        var endpoint = connection.RemoteEndPoint?.ToString() ?? "unknown";
        LogReplicaConnected(endpoint);

        try
        {
            await using (connection)
            {
                // Accept inbound streams from the peer and process one RPC each.
                // For TCP, AcceptInboundStreamAsync returns the single shared
                // stream immediately (it does not wait for data), so we MUST
                // stop the loop as soon as a read hits EOF — otherwise a closed
                // connection (e.g. a readiness probe) spins on read==0 forever,
                // saturating the thread pool and starving real fetch reads (#69).
                // Processing is awaited inline: the TCP stream is shared and
                // lock-serialised anyway, so there is no parallelism to lose.
                while (!ct.IsCancellationRequested && connection.IsConnected)
                {
                    IPeerStreamLease lease;
                    try
                    {
                        lease = await connection.AcceptInboundStreamAsync(ct);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    catch (IOException)
                    {
                        break;
                    }

                    var alive = await HandleSingleRpcAsync(lease, ct);
                    if (!alive)
                        break;
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            LogReplicaClientError(endpoint, ex);
        }
        finally
        {
            LogReplicaDisconnected(endpoint);
        }
    }

    /// <summary>
    /// Process a single RPC on the leased stream. Returns <c>false</c> when the
    /// stream is finished (EOF / bad frame / cancellation / error) so the caller
    /// stops looping on a dead connection instead of spinning.
    /// </summary>
    private async Task<bool> HandleSingleRpcAsync(IPeerStreamLease lease, CancellationToken ct)
    {
        try
        {
            await using (lease)
            {
                var stream = lease.Stream;

                var body = await ReadBodyAsync(stream, ct);
                if (body == null) return false;

                // #60 Inc4 — multiplex the native SRWV inter-broker band onto the shared ReplicationPort.
                // Family-B frames (Fetch=1, Heartbeat=100, Raft=101/102/104) all sit below the native
                // band, so this peek leaves the hot fetch/Raft path untouched; only frames a native peer
                // emits — which no legacy peer ever sends — take the native branch.
                if (_nativeInterBrokerServer is not null && body.Length >= 2 &&
                    NativeInterBrokerServer.IsNativeOpcode(BinaryPrimitives.ReadUInt16BigEndian(body)))
                {
                    await _nativeInterBrokerServer.HandleBodyAsync(stream, body, ct);
                    return true;
                }

                var request = ParseRequest(body);

                // Not this node's to answer (#356): the sender dialled an endpoint that was another node's. It hears
                // nothing and asks elsewhere; an answer from here it would take for the other node's vote or log.
                if (request.ReceiverId is { } receiver && receiver != _config.BrokerId)
                {
                    // Said once per node: a sender whose peer is down asks again with every heartbeat.
                    if (Interlocked.Exchange(ref _receiverTold, receiver) != receiver)
                        LogRequestForAnotherNode(receiver, _config.BrokerId);
                    return false;
                }

                var response = await ProcessRequestAsync(request, ct);
                await WriteResponseAsync(stream, response, ct);
                return true;
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return false;
        }
        catch (ObjectDisposedException)
        {
            // The Raft node behind this server has stopped and this server has not yet (#266): the request goes
            // unanswered and the stream ends, which the peer takes for what it is — a broker that is not there.
            return false;
        }
        catch (Exception ex)
        {
            LogReplicaClientError("stream-rpc", ex);
            return false;
        }
    }

    private static async Task<byte[]?> ReadBodyAsync(Stream stream, CancellationToken ct)
    {
        // Read the 4-byte size prefix EXACTLY: a single ReadAsync may legally return 1-3 bytes
        // (TCP gives no alignment guarantee), and parsing a torn prefix yields a garbage size that
        // desyncs every subsequent RPC on the connection (#77). read == 0 is a clean close between
        // frames; 1-3 bytes is a peer death mid-prefix — both end this stream.
        var sizeBuffer = new byte[4];
        var read = await stream.ReadAtLeastAsync(sizeBuffer, 4, throwOnEndOfStream: false, ct);
        if (read < 4)
            return null;

        var size = BinaryPrimitives.ReadInt32BigEndian(sizeBuffer);
        if (size <= 0 || size > 100 * 1024 * 1024) // Max 100MB
            return null;

        // Read body
        var body = new byte[size];
        await stream.ReadExactlyAsync(body, ct);

        return body;
    }

    // internal static so the S5 fetch-request round-trip test can drive the exact leader parser
    // (field-free; dispatches to the static Parse* helpers).
    internal static ReplicationRequest ParseRequest(byte[] data)
    {
        var offset = 0;

        // API Key
        var apiKey = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
        offset += 2;

        // API Version
        var apiVersion = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
        offset += 2;

        // Correlation ID
        var correlationId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Client ID (nullable string)
        var clientIdLen = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
        offset += 2;
        if (clientIdLen > 0)
            offset += clientIdLen;

        // Parse based on API key
        return apiKey switch
        {
            1 => ParseFetchRequest(data, offset, correlationId), // Fetch
            HeartbeatApiKey => ParseHeartbeatRequest(data, offset, correlationId), // Heartbeat
            RequestVoteApiKey => ParseRequestVoteRequest(data, offset, correlationId), // Raft RequestVote
            AppendEntriesApiKey => ParseAppendEntriesRequest(data, offset, correlationId), // Raft AppendEntries
            PreVoteApiKey => ParsePreVoteRequest(data, offset, correlationId), // Raft PreVote
            RaftTransport.InstallSnapshotApiKey => ParseInstallSnapshotRequest(data, offset, correlationId), // Raft InstallSnapshot
            _ => new ReplicationRequest { ApiKey = apiKey, CorrelationId = correlationId }
        };
    }

    private static ReplicationRequest ParseRequestVoteRequest(byte[] data, int offset, int correlationId)
    {
        var term = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var candidateId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var lastLogIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
        offset += 8;
        var lastLogTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var clusterId = ReadClusterId(data, ref offset);
        var receiverId = ReadReceiver(data, offset);

        return new ReplicationRequest
        {
            ApiKey = RequestVoteApiKey,
            CorrelationId = correlationId,
            ReceiverId = receiverId,
            RequestVoteRequest = new RequestVoteRequest(term, candidateId, lastLogIndex, lastLogTerm, clusterId)
        };
    }

    // What follows a vote request's fields: nothing from a broker of a version before #245, which names no cluster,
    // and no receiver from one of a version before #356.
    private static string? ReadClusterId(byte[] data, ref int offset)
    {
        if (data.Length < offset + 2)
            return null;
        var length = Math.Max((short)-1, BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2)));
        offset += 2;
        if (length < 0 || data.Length < offset + length)
            return null;
        var clusterId = Encoding.UTF8.GetString(data, offset, length);
        offset += length;
        return clusterId;
    }

    private static int? ReadReceiver(byte[] data, int offset)
        => data.Length < offset + 4 ? null : BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));

    private static ReplicationRequest ParsePreVoteRequest(byte[] data, int offset, int correlationId)
    {
        var proposedTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var candidateId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var lastLogIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
        offset += 8;
        var lastLogTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var clusterId = ReadClusterId(data, ref offset);
        var receiverId = ReadReceiver(data, offset);

        return new ReplicationRequest
        {
            ApiKey = PreVoteApiKey,
            CorrelationId = correlationId,
            ReceiverId = receiverId,
            PreVoteRequest = new PreVoteRequest(proposedTerm, candidateId, lastLogIndex, lastLogTerm, clusterId)
        };
    }

    private static ReplicationRequest ParseAppendEntriesRequest(byte[] data, int offset, int correlationId)
    {
        var term = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var leaderId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var prevLogIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
        offset += 8;
        var prevLogTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;
        var leaderCommit = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
        offset += 8;

        var entryCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        var entries = new RaftLogEntry[entryCount];
        for (var i = 0; i < entryCount; i++)
        {
            var entryTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;
            var entryIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
            offset += 8;
            var commandType = (MetadataCommandType)BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;
            var timestamp = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
            offset += 8;
            var dataLength = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;
            var entryData = data.AsSpan(offset, dataLength).ToArray();
            offset += dataLength;

            entries[i] = new RaftLogEntry
            {
                Term = entryTerm,
                Index = entryIndex,
                CommandType = commandType,
                Timestamp = timestamp,
                Data = entryData
            };
        }

        return new ReplicationRequest
        {
            ApiKey = AppendEntriesApiKey,
            CorrelationId = correlationId,
            ReceiverId = ReadReceiver(data, offset),
            AppendEntriesRequest = new AppendEntriesRequest(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit)
        };
    }

    private static ReplicationRequest ParseInstallSnapshotRequest(byte[] data, int offset, int correlationId)
    {
        var term = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset));
        var leaderId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 4));
        var lastIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset + 8));
        var lastTerm = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 16));
        var votersIndex = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset + 20));
        var votersLength = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 28));
        offset += 32;

        RaftConfiguration? voters = null;
        if (votersLength >= 0)
        {
            voters = VoterSetEntry.Decode(data.AsSpan(offset, votersLength).ToArray());
            offset += votersLength;
        }

        var totalLength = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset));
        var position = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 4));
        var length = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 8));
        offset += 12;
        if (totalLength < 0 || position < 0)
            throw new InvalidDataException($"A piece of a snapshot at {position} of {totalLength} bytes is not one.");

        return new ReplicationRequest
        {
            ApiKey = RaftTransport.InstallSnapshotApiKey,
            CorrelationId = correlationId,
            ReceiverId = ReadReceiver(data, offset + length),
            InstallSnapshotRequest = new InstallSnapshotRequest(
                term, leaderId, lastIndex, lastTerm, votersIndex, voters, totalLength, position, data.AsMemory(offset, length))
        };
    }

    private static ReplicationRequest ParseHeartbeatRequest(byte[] data, int offset, int correlationId)
    {
        var request = new ReplicationRequest
        {
            ApiKey = HeartbeatApiKey,
            CorrelationId = correlationId,
            HeartbeatRequest = new HeartbeatRequest(
                BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4)),
                BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 4, 4)),
                BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset + 8, 8)),
                BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 16, 4)),
                BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset + 20, 4))
            )
        };

        return request;
    }

    internal static ReplicationRequest ParseFetchRequest(byte[] data, int offset, int correlationId)
    {
        var request = new ReplicationRequest
        {
            ApiKey = 1,
            CorrelationId = correlationId,
            FetchRequest = new ReplicaFetchRequest()
        };

        // Replica ID
        request.FetchRequest.ReplicaId = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Max Wait Ms
        request.FetchRequest.MaxWaitMs = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Min Bytes
        request.FetchRequest.MinBytes = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Max Bytes
        request.FetchRequest.MaxBytes = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        // Isolation Level
        request.FetchRequest.IsolationLevel = data[offset++];

        // Session ID
        offset += 4;

        // Session Epoch
        offset += 4;

        // Topics
        var topicCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
        offset += 4;

        request.FetchRequest.Topics = [];

        for (int i = 0; i < topicCount; i++)
        {
            var topicData = new ReplicaFetchRequest.TopicData { Topic = "", Partitions = [] };

            // Topic name
            var topicLen = BinaryPrimitives.ReadInt16BigEndian(data.AsSpan(offset, 2));
            offset += 2;
            topicData.Topic = System.Text.Encoding.UTF8.GetString(data, offset, topicLen);
            offset += topicLen;

            // Partitions
            var partitionCount = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
            offset += 4;

            for (int j = 0; j < partitionCount; j++)
            {
                var partitionData = new ReplicaFetchRequest.PartitionData();

                partitionData.Partition = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                // Where Kafka has the leader's epoch, which nothing here asks for: that of the follower's last record.
                partitionData.LastFetchedEpoch = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                partitionData.FetchOffset = BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(offset, 8));
                offset += 8;

                // Log start offset
                offset += 8;

                partitionData.PartitionMaxBytes = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(offset, 4));
                offset += 4;

                topicData.Partitions.Add(partitionData);
            }

            request.FetchRequest.Topics.Add(topicData);
        }

        return request;
    }

    private async Task<PooledFrame> ProcessRequestAsync(ReplicationRequest request, CancellationToken ct)
    {
        return request.ApiKey switch
        {
            1 => await HandleFetchAsync(request, ct),
            HeartbeatApiKey => HandleHeartbeat(request),
            RequestVoteApiKey => await HandleRequestVoteAsync(request, ct),
            AppendEntriesApiKey => await HandleAppendEntriesAsync(request, ct),
            PreVoteApiKey => await HandlePreVoteAsync(request, ct),
            RaftTransport.InstallSnapshotApiKey => await HandleInstallSnapshotAsync(request, ct),
            _ => BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.UnsupportedVersion)
        };
    }

    private async Task<PooledFrame> HandleRequestVoteAsync(ReplicationRequest request, CancellationToken ct)
    {
        if (_raftNode == null || request.RequestVoteRequest == null)
        {
            return BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.Unknown);
        }

        var response = await _raftNode.HandleRequestVoteAsync(request.RequestVoteRequest, ct);
        return SerializeRequestVoteResponse(request.CorrelationId, response);
    }

    private async Task<PooledFrame> HandleAppendEntriesAsync(ReplicationRequest request, CancellationToken ct)
    {
        if (_raftNode == null || request.AppendEntriesRequest == null)
        {
            return BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.Unknown);
        }

        var response = await _raftNode.HandleAppendEntriesAsync(request.AppendEntriesRequest, ct);
        return SerializeAppendEntriesResponse(request.CorrelationId, response);
    }

    private async Task<PooledFrame> HandlePreVoteAsync(ReplicationRequest request, CancellationToken ct)
    {
        if (_raftNode == null || request.PreVoteRequest == null)
        {
            return BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.Unknown);
        }

        var response = await _raftNode.HandlePreVoteAsync(request.PreVoteRequest, ct);
        return SerializePreVoteResponse(request.CorrelationId, response);
    }

    private async Task<PooledFrame> HandleInstallSnapshotAsync(ReplicationRequest request, CancellationToken ct)
    {
        if (_raftNode == null || request.InstallSnapshotRequest == null)
        {
            return BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.Unknown);
        }

        var response = await _raftNode.HandleInstallSnapshotAsync(request.InstallSnapshotRequest, ct);
        var frame = NewFrame(12, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.CorrelationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], response.Term);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 8)..], response.Received);
        return frame;
    }

    private static PooledFrame SerializePreVoteResponse(int correlationId, PreVoteResponse response)
    {
        var frame = NewFrame(9, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], response.Term);
        span[o + 8] = (byte)(response.VoteGranted ? 1 : 0);
        return frame;
    }

    private static PooledFrame SerializeRequestVoteResponse(int correlationId, RequestVoteResponse response)
    {
        var frame = NewFrame(9, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], response.Term);
        span[o + 8] = (byte)(response.VoteGranted ? 1 : 0);
        return frame;
    }

    private static PooledFrame SerializeAppendEntriesResponse(int correlationId, AppendEntriesResponse response)
    {
        var frame = NewFrame(17, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], response.Term);
        span[o + 8] = (byte)(response.Success ? 1 : 0);
        BinaryPrimitives.WriteInt64BigEndian(span[(o + 9)..], response.MatchIndex);
        return frame;
    }

    private PooledFrame HandleHeartbeat(ReplicationRequest request)
    {
        // A broker that sends its heartbeat here is up and reaches this port: what a Raft node that waits for a
        // peer before its first election waits to be told.
        if (request.HeartbeatRequest is { } heartbeat)
            _raftNode?.NotePeerHeard(heartbeat.BrokerId);

        if (_heartbeatManager == null || request.HeartbeatRequest == null)
        {
            return BuildErrorResponse(request.CorrelationId, ClusterRpcStatus.Unknown);
        }

        var response = _heartbeatManager.ProcessHeartbeat(request.HeartbeatRequest);
        return SerializeHeartbeatResponse(request.CorrelationId, response);
    }

    private static PooledFrame SerializeHeartbeatResponse(int correlationId, HeartbeatResponse response)
    {
        var frame = NewFrame(21, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], response.BrokerId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 8)..], response.BrokerEpoch);
        BinaryPrimitives.WriteInt64BigEndian(span[(o + 12)..], response.Timestamp);
        span[o + 20] = (byte)(response.IsController ? 1 : 0);
        return frame;
    }

    /// <summary>
    /// Per-partition fetch result gathered in pass 1 of <see cref="HandleFetchAsync"/> so the exact
    /// response size is known before serializing. <see cref="Records"/> is the concatenated record
    /// batches as a single contiguous slice (empty for an error partition, which serializes with
    /// zero-length records).
    /// </summary>
    private readonly record struct FetchPartitionResult(
        int Partition,
        ClusterRpcStatus Status,
        long HighWatermark,
        long LogStartOffset,
        ReadOnlyMemory<byte> Records,
        int BatchBytes,
        EpochEnd? Diverging = null);

    /// <summary>Fixed serialized size of one fetch partition response, excluding the record batches.</summary>
    private const int FetchPartitionFixedBytes = 4 + 2 + 8 + 8 + 8 + 4 + 4 + 4;

    /// <summary>What pass 1 of <see cref="HandleFetchAsync"/> read.</summary>
    /// <param name="Topics">The partitions by topic.</param>
    /// <param name="BodySize">The exact size of the response.</param>
    /// <param name="CanWait">Whether nothing was there, and every partition can tell when that changes.</param>
    private readonly record struct FetchRead(
        List<(byte[] Name, List<FetchPartitionResult> Partitions)> Topics, int BodySize, bool CanWait);

    private async Task<PooledFrame> HandleFetchAsync(ReplicationRequest request, CancellationToken ct)
    {
        var fetchRequest = request.FetchRequest!;

        // The fetch is also the follower's report of how far it is, which the first read passes on: a producer that
        // waits for that does not wait for the end of this fetch.
        var deadline = Environment.TickCount64 + fetchRequest.MaxWaitMs;
        var read = await ReadForFollowerAsync(fetchRequest, reportPosition: true, ct);
        while (read.CanWait && await WaitForAppendAsync(fetchRequest, deadline, ct))
            read = await ReadForFollowerAsync(fetchRequest, reportPosition: false, ct);

        var (topics, bodySize, _) = read;

        // Pass 2 — serialize into the exact-size frame.
        var frame = NewFrame(bodySize, out var o);
        var span = frame.Span;

        BinaryPrimitives.WriteInt32BigEndian(span[o..], request.CorrelationId); o += 4;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], 0); o += 4;            // throttle time
        BinaryPrimitives.WriteInt16BigEndian(span[o..], 0); o += 2;            // error code
        BinaryPrimitives.WriteInt32BigEndian(span[o..], 0); o += 4;            // session id
        BinaryPrimitives.WriteInt32BigEndian(span[o..], topics.Count); o += 4;

        foreach (var (name, partitions) in topics)
        {
            BinaryPrimitives.WriteInt16BigEndian(span[o..], (short)name.Length); o += 2;
            name.CopyTo(span[o..]); o += name.Length;
            BinaryPrimitives.WriteInt32BigEndian(span[o..], partitions.Count); o += 4;

            foreach (var p in partitions)
            {
                BinaryPrimitives.WriteInt32BigEndian(span[o..], p.Partition); o += 4;
                BinaryPrimitives.WriteInt16BigEndian(span[o..], (short)p.Status); o += 2;
                BinaryPrimitives.WriteInt64BigEndian(span[o..], p.HighWatermark); o += 8;
                // Two fields a follower has no use for, the last stable offset and the preferred replica, say where its
                // log parts from this one. A version before this one skips them.
                BinaryPrimitives.WriteInt64BigEndian(span[o..], p.Diverging?.Offset ?? -1L); o += 8;
                BinaryPrimitives.WriteInt64BigEndian(span[o..], p.LogStartOffset); o += 8;
                BinaryPrimitives.WriteInt32BigEndian(span[o..], 0); o += 4;    // aborted transactions
                BinaryPrimitives.WriteInt32BigEndian(span[o..], p.Diverging?.Epoch ?? -1); o += 4;
                BinaryPrimitives.WriteInt32BigEndian(span[o..], p.BatchBytes); o += 4;

                if (p.Records.Length == 0)
                    continue;
                p.Records.Span.CopyTo(span[o..]);
                o += p.Records.Length;
            }
        }

        return frame;
    }

    /// <summary>
    /// Holds a fetch that found nothing until something is appended to one of its partitions, or until
    /// <paramref name="deadline"/>: the follower's <c>replica.fetch.wait.max.ms</c>. Answered at once, the follower paused
    /// before it asked again, and a record written meanwhile waited for the end of the pause.
    /// </summary>
    /// <returns>Whether to read again.</returns>
    private async Task<bool> WaitForAppendAsync(ReplicaFetchRequest fetchRequest, long deadline, CancellationToken ct)
    {
        var left = deadline - Environment.TickCount64;
        if (left <= 0)
            return false;

        using var enough = CancellationTokenSource.CreateLinkedTokenSource(ct);
        enough.CancelAfter(TimeSpan.FromMilliseconds(left));
        var logs = new List<(IPartitionLog Log, long Offset)>();
        foreach (var topic in fetchRequest.Topics)
        {
            foreach (var partition in topic.Partitions)
            {
                // The log is gone: the topic was deleted since the read, which the next read says.
                if (_logManager.GetLog(new TopicPartition { Topic = topic.Topic, Partition = partition.Partition }) is not { } log)
                    return true;
                logs.Add((log, partition.FetchOffset));
            }
        }

        // What is appended, and not only what consumers may read: that waits for this follower.
        var waits = logs.ConvertAll(l => l.Log.WaitForAppendAsync(l.Offset, Timeout.InfiniteTimeSpan, enough.Token));

        var first = await Task.WhenAny(waits);
        await enough.CancelAsync();
        await Task.WhenAll(waits);
        ct.ThrowIfCancellationRequested();
        return await first;
    }

    /// <summary>
    /// Pass 1 of a fetch — read the requested batches and pre-compute the exact response size, so pass 2 can
    /// serialize into a single right-sized frame: no MemoryStream growth chain, no ToArray copy,
    /// and each record batch is copied exactly once (into the frame the transport writes).
    /// </summary>
    private async Task<FetchRead> ReadForFollowerAsync(ReplicaFetchRequest fetchRequest, bool reportPosition, CancellationToken ct)
    {
        var bodySize = 4 + 4 + 2 + 4 + 4; // correlation id + throttle + error code + session id + topic count
        var topics = new List<(byte[] Name, List<FetchPartitionResult> Partitions)>(fetchRequest.Topics.Count);
        var canWait = fetchRequest.Topics.Count > 0;

        foreach (var topicData in fetchRequest.Topics)
        {
            var name = System.Text.Encoding.UTF8.GetBytes(topicData.Topic);
            bodySize += 2 + name.Length + 4; // name length + name + partition count
            var partitions = new List<FetchPartitionResult>(topicData.Partitions.Count);

            foreach (var partitionData in topicData.Partitions)
            {
                var tp = new TopicPartition { Topic = topicData.Topic, Partition = partitionData.Partition };

                if (!_replicaManager.IsLeader(tp))
                {
                    // The follower is told of this now, as Kafka does it.
                    canWait = false;
                    partitions.Add(new FetchPartitionResult(
                        partitionData.Partition, ClusterRpcStatus.NotLeaderForPartition, 0L, 0L, default, 0));
                    bodySize += FetchPartitionFixedBytes;
                    continue;
                }

                // Read before the records: a log that already reached further and still gives nothing has nothing to
                // wait for, it would end the wait at once and for ever.
                var log = _logManager.GetOrCreateLog(tp);
                var reached = log.NextOffset > partitionData.FetchOffset;

                // Not counted as the follower's position: what it has up to there are not all this leader's records.
                if (PartsFrom(log, partitionData) is { } diverging)
                {
                    canWait = false;
                    partitions.Add(new FetchPartitionResult(
                        partitionData.Partition, ClusterRpcStatus.None, _replicaManager.GetHighWatermark(tp),
                        log.LogStartOffset, default, 0, diverging));
                    bodySize += FetchPartitionFixedBytes;
                    continue;
                }

                // It asks for records that are gone, and goes on where the log starts.
                if (partitionData.FetchOffset < log.LogStartOffset)
                    canWait = false;

                // Contiguous read: one slice over the concatenated batches instead of a List<byte[]> plus
                // its per-batch heap arrays. The returned memory stays valid until pass 2 copies it into
                // the frame (same lifetime the client fetch path already relies on).
                var (records, _) = await log.ReadBatchesContiguousAsync(
                    partitionData.FetchOffset, partitionData.PartitionMaxBytes, ct);
                canWait &= records.Length == 0 && !reached;

                // Update follower position for ISR tracking
                if (reportPosition && partitionData.FetchOffset >= log.LogStartOffset)
                    _replicaManager.UpdateFollowerFetchPosition(tp, fetchRequest.ReplicaId, partitionData.FetchOffset);

                var hw = _replicaManager.GetHighWatermark(tp);

                partitions.Add(new FetchPartitionResult(
                    partitionData.Partition, ClusterRpcStatus.None, hw, log.LogStartOffset, records, records.Length));
                bodySize += FetchPartitionFixedBytes + records.Length;
            }

            topics.Add((name, partitions));
        }

        return new FetchRead(topics, bodySize, canWait);
    }

    /// <summary>
    /// Where the follower's log parts from this leader's (KIP-101): the end here of the epoch of its last record, or of the
    /// last epoch before that one, if its log goes on past it. Null where it does not, or where one of them cannot tell.
    /// </summary>
    private static EpochEnd? PartsFrom(IPartitionLog log, ReplicaFetchRequest.PartitionData asked)
        => log.EndOfLeaderEpoch(asked.LastFetchedEpoch) is { } end
           && (end.Epoch < asked.LastFetchedEpoch || end.Offset < asked.FetchOffset)
            ? end
            : null;

    private static PooledFrame BuildErrorResponse(int correlationId, ClusterRpcStatus errorCode)
    {
        var frame = NewFrame(18, out var o);
        var span = frame.Span;
        BinaryPrimitives.WriteInt32BigEndian(span[o..], correlationId);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 4)..], 0);              // throttle time
        BinaryPrimitives.WriteInt16BigEndian(span[(o + 8)..], (short)errorCode);
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 10)..], 0);             // session id
        BinaryPrimitives.WriteInt32BigEndian(span[(o + 14)..], 0);             // topics count
        return frame;
    }

    /// <summary>
    /// A response frame — <c>[int32 size][body]</c> — backed by a pooled array. The array is rented
    /// from <see cref="ArrayPool{T}"/> and may be larger than requested, so <see cref="Length"/> travels
    /// with it: <see cref="Span"/>/<see cref="Memory"/> expose exactly the frame bytes (the padded tail
    /// is never written or sent, keeping the wire byte-identical). The buffer is returned to the pool by
    /// <see cref="WriteResponseAsync"/> after a successful write.
    /// </summary>
    private readonly struct PooledFrame(byte[] buffer, int length)
    {
        public byte[] Buffer { get; } = buffer;
        public int Length { get; } = length;
        public Span<byte> Span => Buffer.AsSpan(0, Length);
        public ReadOnlyMemory<byte> Memory => Buffer.AsMemory(0, Length);
    }

    /// <summary>
    /// Rent a response frame — <c>[int32 size][body]</c> — from the shared array pool with the size
    /// prefix already filled in, so <see cref="WriteResponseAsync"/> hands the complete frame to the
    /// transport in one write (instead of a separate 4-byte prefix write per response) and then returns
    /// the buffer to the pool. <paramref name="offset"/> points at the body start; every response
    /// builder in this class returns such a frame.
    /// </summary>
    private static PooledFrame NewFrame(int bodySize, out int offset)
    {
        var length = 4 + bodySize;
        var buffer = ArrayPool<byte>.Shared.Rent(length);
        BinaryPrimitives.WriteInt32BigEndian(buffer, bodySize);
        offset = 4;
        return new PooledFrame(buffer, length);
    }

    private static async Task WriteResponseAsync(Stream stream, PooledFrame frame, CancellationToken ct)
    {
        // Return the pooled buffer ONLY after a fully successful write+flush. If either await throws
        // (cancellation or I/O fault), a canceled-but-still-draining socket send may still pin the
        // buffer; returning it then would let the next RPC rent+overwrite it mid-send and transmit
        // corruption. On that path we deliberately drop the rent to GC — exactly the old non-pooled
        // behavior, and the follower's CRC-Validate + idempotent re-fetch self-heals a garbled frame.
        await stream.WriteAsync(frame.Memory, ct);
        await stream.FlushAsync(ct);
        ArrayPool<byte>.Shared.Return(frame.Buffer);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "A request of the metadata log for node {ReceiverId} arrived at node {NodeId} and is not answered: the sender has an endpoint that was the other node's")]
    private partial void LogRequestForAnotherNode(int receiverId, int nodeId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Replication server started on port {Port}")]
    private partial void LogReplicationServerStarted(int port);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Replica connected from {Endpoint}")]
    private partial void LogReplicaConnected(string endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Replica disconnected: {Endpoint}")]
    private partial void LogReplicaDisconnected(string endpoint);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error accepting replica connection")]
    private partial void LogAcceptError(Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error handling replica client {Endpoint}")]
    private partial void LogReplicaClientError(string endpoint, Exception ex);

}

internal sealed class ReplicationRequest
{
    public short ApiKey { get; set; }
    public int CorrelationId { get; set; }

    /// <summary>The node a Raft request is for; null in the other requests and from a broker that names none.</summary>
    public int? ReceiverId { get; set; }
    public ReplicaFetchRequest? FetchRequest { get; set; }
    public HeartbeatRequest? HeartbeatRequest { get; set; }
    public RequestVoteRequest? RequestVoteRequest { get; set; }
    public AppendEntriesRequest? AppendEntriesRequest { get; set; }
    public PreVoteRequest? PreVoteRequest { get; set; }
    public InstallSnapshotRequest? InstallSnapshotRequest { get; set; }
}
