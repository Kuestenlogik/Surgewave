using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.ConsumerGroups;
using Kuestenlogik.Surgewave.Protocol.Native.Serialization;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>
/// Sends a request to the broker of the cluster that answers for it: the leader of a partition, or the coordinator of
/// a consumer group (#282).
/// </summary>
/// <remarks>
/// <para>
/// The client has one connection of its own, to the broker it was given or found, and everything goes over it until a
/// broker refuses a request because another one is responsible. Then the client asks its broker who, connects there and
/// sends the request again; the next one for the same partition or group goes there at once. A broker that runs alone
/// refuses nothing, so a client of one never asks and never has a second connection. While nobody is responsible, in
/// an election, the refusal is the caller's: whether and for how long to ask again is not decided here.
/// </para>
/// <para>
/// A refusal says that the broker did nothing, so sending again is safe. A connection that is lost while a request
/// waits for its answer does not: that request fails, as it does on the client's own connection, and only the route is
/// forgotten.
/// </para>
/// <para>
/// Requests of transactions are not sent on: the transaction lives at the broker that began it.
/// </para>
/// </remarks>
internal sealed class ClusterRoutes(SurgewaveConnectionManager own) : IAsyncDisposable
{
    // How often a request is sent before its refusal is handed to the caller, where each refusal names another broker.
    private const int MaxAttempts = 4;

    // The leader is a broker its peer has just named, so it is there or it is not.
    private static readonly TimeSpan PeerConnectTimeout = TimeSpan.FromSeconds(10);

    private readonly ConcurrentDictionary<Destination, BrokerAddress> _routes = new();
    private readonly Dictionary<BrokerAddress, SurgewaveConnectionManager> _peers = [];

    // Never disposed, and holds nothing that would need it: a request that waits for its turn while the client is
    // disposed must get it, to find the client disposed.
#pragma warning disable CA2213
    private readonly SemaphoreSlim _connecting = new(1, 1);
#pragma warning restore CA2213
    private bool _disposed;

    /// <summary>What a request is for: a partition of a topic, or, with a negative partition, a consumer group.</summary>
    internal readonly record struct Destination(string Name, int Partition)
    {
        public static Destination Group(string groupId) => new(groupId, -1);

        public bool IsGroup => Partition < 0;
    }

    /// <summary>Sends the request to whoever answers for <paramref name="destination"/>. The caller disposes the lease.</summary>
    public async Task<SurgewaveResponseLease> SendAsync(
        Destination destination, SurgewaveOpCode opCode, ReadOnlyMemory<byte> payload, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            var routed = _routes.TryGetValue(destination, out var address);
            var connection = routed ? await PeerAsync(address, cancellationToken).ConfigureAwait(false) : own;
            if (connection is null)
            {
                // It cannot be reached from here: gone, or advertised under a name that means nothing here. The
                // client's own broker says what there is to say.
                Forget(destination, address);
                connection = own;
                routed = false;
            }

            SurgewaveResponseLease response;
            try
            {
                response = await connection.SendRequestLeasedAsync(opCode, payload, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (routed && ex is not OperationCanceledException)
            {
                Forget(destination, address);
                throw;
            }

            if (!IsRefused(destination, response) || attempt == MaxAttempts || !own.CanConnectElsewhere)
                return response;

            var found = await FindAsync(destination, cancellationToken).ConfigureAwait(false);
            if (routed)
                Forget(destination, address);

            // The same broker or none: it is not settled yet who answers for it, and the refusal says so.
            if (found is not { } broker || (routed && broker == address)
                || await PeerAsync(broker, cancellationToken).ConfigureAwait(false) is null)
            {
                return response;
            }

            _routes[destination] = broker;
            response.Dispose();
        }
    }

    // A group's requests are answered with a frame that is no error and names the error first in its payload.
    private static bool IsRefused(Destination destination, SurgewaveResponseLease response)
    {
        if (!destination.IsGroup)
            return response.Header.ErrorCode == SurgewaveErrorCode.NotLeader;

        return response.Header.ErrorCode == SurgewaveErrorCode.NotCoordinator
            || (response.Header.ErrorCode == SurgewaveErrorCode.None
                && response.Payload.Length >= sizeof(ushort)
                && BinaryPrimitives.ReadUInt16BigEndian(response.Payload.Span) == (ushort)SurgewaveErrorCode.NotCoordinator);
    }

    private void Forget(Destination destination, BrokerAddress address)
        => _routes.TryRemove(new KeyValuePair<Destination, BrokerAddress>(destination, address));

    // Who answers for it, as the client's own broker knows; null where it knows nobody at the moment.
    private Task<BrokerAddress?> FindAsync(Destination destination, CancellationToken cancellationToken)
        => destination.IsGroup
            ? FindCoordinatorAsync(destination.Name, cancellationToken)
            : FindLeaderAsync(destination.Name, destination.Partition, cancellationToken);

    private async Task<BrokerAddress?> FindCoordinatorAsync(string groupId, CancellationToken cancellationToken)
    {
        var request = new FindCoordinatorRequestPayload { Key = groupId, KeyType = 0 };
        var buffer = ArrayPool<byte>.Shared.Rent(request.EstimateSize());
        try
        {
            using var response = await own.SendRequestLeasedAsync(
                SurgewaveOpCode.FindCoordinator, buffer.AsMemory(0, Written(buffer)), cancellationToken).ConfigureAwait(false);
            if (response.Header.ErrorCode != SurgewaveErrorCode.None)
                return null;

            var reader = new SurgewavePayloadReader(response.Payload.Span);
            var found = FindCoordinatorResponsePayload.Read(ref reader);
            return found.ErrorCode == 0 && found.Host.Length > 0 ? new BrokerAddress(found.Host, found.Port) : null;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        int Written(byte[] target)
        {
            var writer = new SurgewavePayloadWriter(target);
            request.Write(ref writer);
            return writer.Position;
        }
    }

    private async Task<BrokerAddress?> FindLeaderAsync(string topic, int partition, CancellationToken cancellationToken)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(4 + System.Text.Encoding.UTF8.GetMaxByteCount(topic.Length));
        try
        {
            using var response = await own.SendRequestLeasedAsync(
                SurgewaveOpCode.GetMetadata, buffer.AsMemory(0, Written(buffer)), cancellationToken).ConfigureAwait(false);
            return response.Header.ErrorCode == SurgewaveErrorCode.None
                ? LeaderIn(response.Payload.Span, topic, partition)
                : null;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        int Written(byte[] target)
        {
            var writer = new SurgewavePayloadWriter(target);
            writer.WriteInt16(1);
            writer.WriteString(topic);
            return writer.Position;
        }
    }

    // The metadata answer: the brokers with their addresses, then the topics with the leader of each partition.
    private static BrokerAddress? LeaderIn(ReadOnlySpan<byte> metadata, string topic, int partition)
    {
        var reader = new SurgewavePayloadReader(metadata);
        var brokers = new Dictionary<int, BrokerAddress>();
        for (int i = 0, count = reader.ReadInt16(); i < count; i++)
        {
            var id = reader.ReadInt32();
            brokers[id] = new BrokerAddress(reader.ReadString() ?? "", reader.ReadInt32());
        }

        for (int i = 0, count = reader.ReadInt16(); i < count; i++)
        {
            reader.ReadInt16(); // the topic's error
            var isTheTopic = reader.ReadString() == topic;
            for (int p = 0, partitions = reader.ReadInt32(); p < partitions; p++)
            {
                reader.ReadInt16(); // the partition's error: without a leader, which is what -1 says
                var id = reader.ReadInt32();
                var leader = reader.ReadInt32();
                if (isTheTopic && id == partition)
                    return brokers.TryGetValue(leader, out var address) ? address : null;
            }
        }

        return null;
    }

    // The connection to another broker, made when it is first needed; null where it cannot be made.
    private async Task<SurgewaveConnectionManager?> PeerAsync(BrokerAddress address, CancellationToken cancellationToken)
    {
        await _connecting.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (_peers.TryGetValue(address, out var peer))
            {
                if (peer.HasAConnection)
                    return peer;

                // A lost connection is not made again on the old one: its place goes to a new one.
                _peers.Remove(address);
                await peer.DisposeAsync().ConfigureAwait(false);
            }

            peer = own.ForBroker(address, PeerConnectTimeout);
            try
            {
                await peer.ConnectAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                await peer.DisposeAsync().ConfigureAwait(false);
                if (ex is OperationCanceledException && cancellationToken.IsCancellationRequested)
                    throw;
                return null;
            }

            _peers[address] = peer;
            return peer;
        }
        finally
        {
            _connecting.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _connecting.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
                return;
            _disposed = true;
            foreach (var peer in _peers.Values)
                await peer.DisposeAsync().ConfigureAwait(false);
            _peers.Clear();
        }
        finally
        {
            _connecting.Release();
        }
    }
}
