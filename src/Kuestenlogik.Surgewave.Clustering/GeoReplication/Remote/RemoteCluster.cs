using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;

/// <summary>A broker of the remote cluster, as its clients reach it.</summary>
internal readonly record struct RemoteEndpoint(string Host, int Port)
{
    public override string ToString() => $"{Host}:{Port}";

    /// <summary>The endpoints of a bootstrap list: <c>host:port</c>, <c>[::1]:port</c>, or a host on Kafka's own port.</summary>
    public static IReadOnlyList<RemoteEndpoint> Parse(string servers)
    {
        var endpoints = new List<RemoteEndpoint>();
        foreach (var server in servers.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            var colon = server.LastIndexOf(':');
            var hasPort = colon > 0 && server.IndexOf(']', StringComparison.Ordinal) < colon && int.TryParse(server.AsSpan(colon + 1), out _);
            var host = (hasPort ? server[..colon] : server).Trim('[', ']');
            endpoints.Add(new RemoteEndpoint(host, hasPort ? int.Parse(server.AsSpan(colon + 1), System.Globalization.CultureInfo.InvariantCulture) : 9092));
        }
        return endpoints;
    }
}

/// <summary>The remote cluster as its metadata has it: its brokers, and its topics with the leader of each partition.</summary>
internal sealed record RemoteMetadata(
    IReadOnlyDictionary<int, RemoteEndpoint> Brokers, string? ClusterId, IReadOnlyDictionary<string, RemoteTopic> Topics);

/// <summary>A topic of the remote cluster; <paramref name="Leaders"/> has the leader of each partition, -1 for none.</summary>
internal sealed record RemoteTopic(string Name, bool IsInternal, int[] Leaders);

/// <summary>What the remote cluster answered a fetch with for one partition.</summary>
internal readonly record struct RemoteRecords(short Error, long HighWatermark, ReadOnlyMemory<byte> Records);

/// <summary>An access rule of the remote cluster, in the numbers of Kafka's protocol.</summary>
public readonly record struct RemoteAcl(
    sbyte ResourceType, string ResourceName, sbyte PatternType, string Principal, string Host, sbyte Operation, sbyte Permission);

/// <summary>The remote cluster refused a request.</summary>
public sealed class RemoteErrorException(string request, short error, string? reason = null)
    : Exception($"The remote cluster refused {request}: error {error}{(string.IsNullOrEmpty(reason) ? "" : $" ({reason})")}")
{
    /// <summary>Kafka's error code.</summary>
    public short Error { get; } = error;
}

/// <summary>The requests a cluster link makes, in versions that every Kafka since 2.4 and Surgewave answers.</summary>
internal static class RemoteApi
{
    public const short Fetch = 1;
    public const short ListOffsets = 2;
    public const short Metadata = 3;
    public const short OffsetFetch = 9;
    public const short FindCoordinator = 10;
    public const short ListGroups = 16;
    public const short SaslHandshake = 17;
    public const short DescribeAcls = 29;
    public const short DescribeConfigs = 32;
    public const short SaslAuthenticate = 36;

    public const long Latest = -1;
    public const long Earliest = -2;
}

/// <summary>
/// The remote cluster of a link, as a Kafka client has one (#7): it finds the brokers over any bootstrap server, asks
/// the leader of each partition and the coordinator of each group, and connects anew where a connection broke.
/// </summary>
/// <remarks>The link had one connection, to the first bootstrap server, for as long as it lasted, and asked it for everything.</remarks>
internal sealed class RemoteCluster(ClusterLinkConfig config, IPeerTransport transport) : IAsyncDisposable
{
    private const string AdminLane = "admin";

    private readonly IReadOnlyList<RemoteEndpoint> _bootstrap = RemoteEndpoint.Parse(config.RemoteBootstrapServers);
    private readonly ConcurrentDictionary<(RemoteEndpoint Broker, string Lane), Slot> _connections = new();
    private volatile RemoteMetadata? _metadata;
    private volatile bool _disposed;

    /// <summary>What <see cref="RefreshAsync"/> learned last, <c>null</c> before the first answer.</summary>
    public RemoteMetadata? Metadata => _metadata;

    public bool IsConnected => _connections.Values.Any(s => s.Connection is { IsUsable: true });

    /// <summary>The broker that leads the partition, as of the last metadata.</summary>
    public RemoteEndpoint? LeaderOf(string topic, int partition)
        => _metadata is { } metadata && metadata.Topics.TryGetValue(topic, out var known) && (uint)partition < (uint)known.Leaders.Length
            && metadata.Brokers.TryGetValue(known.Leaders[partition], out var broker)
            ? broker
            : null;

    /// <summary>Asks for the cluster's metadata, one broker after the other until one answers.</summary>
    public async Task<RemoteMetadata> RefreshAsync(CancellationToken cancellationToken)
        => _metadata = await AskAnyAsync(async broker =>
        {
            var answer = await AskAsync(broker, AdminLane, RemoteApi.Metadata, 8, static w =>
            {
                w.Int32(-1); // all topics
                w.Bool(false); // none created
                w.Bool(false);
                w.Bool(false);
            }, cancellationToken).ConfigureAwait(false);
            return ReadMetadata(answer);
        }, cancellationToken).ConfigureAwait(false);

    private static RemoteMetadata ReadMetadata(ReadOnlyMemory<byte> answer)
    {
        var r = new KafkaResponseReader(answer);
        r.Int32(); // throttle time
        var brokers = new Dictionary<int, RemoteEndpoint>();
        for (var i = r.Count(); i > 0; i--)
        {
            var id = r.Int32();
            brokers[id] = new RemoteEndpoint(r.String() ?? "", r.Int32());
            r.String(); // rack
        }
        var clusterId = r.String();
        r.Int32(); // controller
        var topics = new Dictionary<string, RemoteTopic>(StringComparer.Ordinal);
        for (var i = r.Count(); i > 0; i--)
        {
            var error = r.Int16();
            var name = r.String() ?? "";
            var isInternal = r.Bool();
            var leaders = new SortedDictionary<int, int>();
            for (var p = r.Count(); p > 0; p--)
            {
                r.Int16(); // error
                var index = r.Int32();
                leaders[index] = r.Int32();
                r.Int32(); // leader epoch
                r.SkipInt32s(); // replicas
                r.SkipInt32s(); // in-sync replicas
                r.SkipInt32s(); // offline replicas
            }
            r.Int32(); // authorized operations
            if (error == 0 && leaders.Count > 0)
                topics[name] = new RemoteTopic(name, isInternal, [.. leaders.Values]);
        }
        return new RemoteMetadata(brokers, clusterId, topics);
    }

    /// <summary>
    /// Fetches from the leader of the partitions, which waits up to <paramref name="wait"/> for records where it has
    /// none. Every <paramref name="lane"/> has a connection of its own, so such a wait holds up nothing else.
    /// </summary>
    public async Task<IReadOnlyDictionary<(string Topic, int Partition), RemoteRecords>> FetchAsync(
        RemoteEndpoint leader, string lane, IReadOnlyCollection<(string Topic, int Partition, long Offset)> partitions,
        int maxBytes, TimeSpan wait, CancellationToken cancellationToken)
    {
        var answer = await AskAsync(leader, lane, RemoteApi.Fetch, 11, w =>
        {
            w.Int32(-1); // a consumer
            w.Int32((int)wait.TotalMilliseconds);
            w.Int32(1); // min bytes
            w.Int32(maxBytes);
            w.Int8(0); // read uncommitted: the markers come along, and tell the consumers here
            w.Int32(0); // no session
            w.Int32(-1);
            WriteByTopic(w, partitions, static p => p.Topic, (w2, p) =>
            {
                w2.Int32(p.Partition);
                w2.Int32(-1); // leader epoch
                w2.Int64(p.Offset);
                w2.Int64(-1); // log start offset, of followers
                w2.Int32(maxBytes);
            });
            w.Int32(0); // forgotten topics
            w.String("");
        }, cancellationToken, wait).ConfigureAwait(false);

        var r = new KafkaResponseReader(answer);
        r.Int32(); // throttle time
        if (r.Int16() is not 0 and var refused)
            throw new RemoteErrorException("a fetch", refused);
        r.Int32(); // session
        var fetched = new Dictionary<(string, int), RemoteRecords>();
        for (var t = r.Count(); t > 0; t--)
        {
            var topic = r.String() ?? "";
            for (var p = r.Count(); p > 0; p--)
            {
                var index = r.Int32();
                var error = r.Int16();
                var highWatermark = r.Int64();
                r.Int64(); // last stable offset
                r.Int64(); // log start offset
                for (var a = r.Count(); a > 0; a--)
                {
                    r.Int64();
                    r.Int64();
                }
                r.Int32(); // preferred read replica
                fetched[(topic, index)] = new RemoteRecords(error, highWatermark, r.Bytes());
            }
        }
        return fetched;
    }

    /// <summary>
    /// The first offset (<see cref="RemoteApi.Earliest"/>) or the end (<see cref="RemoteApi.Latest"/>) of each of the
    /// partitions, from their leaders. One without a leader is left out.
    /// </summary>
    public async Task<IReadOnlyDictionary<(string Topic, int Partition), long>> OffsetsAsync(
        IEnumerable<(string Topic, int Partition)> partitions, long which, CancellationToken cancellationToken)
    {
        var offsets = new Dictionary<(string, int), long>();
        var byLeader = partitions.Select(p => (Partition: p, Leader: LeaderOf(p.Topic, p.Partition)))
            .Where(p => p.Leader is not null).GroupBy(p => p.Leader!.Value, p => p.Partition);
        var answers = await Task.WhenAll(byLeader.Select(g => AskAsync(g.Key, AdminLane, RemoteApi.ListOffsets, 2, w =>
        {
            w.Int32(-1);
            w.Int8(0);
            WriteByTopic(w, g, static p => p.Topic, (w2, p) =>
            {
                w2.Int32(p.Partition);
                w2.Int64(which);
            });
        }, cancellationToken))).ConfigureAwait(false);

        foreach (var answer in answers)
        {
            var r = new KafkaResponseReader(answer);
            r.Int32(); // throttle time
            for (var t = r.Count(); t > 0; t--)
            {
                var topic = r.String() ?? "";
                for (var p = r.Count(); p > 0; p--)
                {
                    var index = r.Int32();
                    var error = r.Int16();
                    r.Int64(); // timestamp
                    var offset = r.Int64();
                    if (error == 0)
                        offsets[(topic, index)] = offset;
                }
            }
        }
        return offsets;
    }

    /// <summary>What each of the topics is configured with apart from the remote cluster's defaults.</summary>
    public async Task<IReadOnlyDictionary<string, IReadOnlyDictionary<string, string>>> TopicConfigsAsync(
        IReadOnlyCollection<string> topics, CancellationToken cancellationToken)
    {
        const sbyte topicResource = 2, setOnTheTopic = 1;
        var configs = new Dictionary<string, IReadOnlyDictionary<string, string>>(StringComparer.Ordinal);
        foreach (var some in topics.Chunk(200))
        {
            var answer = await AskAnyAsync(broker => AskAsync(broker, AdminLane, RemoteApi.DescribeConfigs, 1, w =>
            {
                w.Int32(some.Length);
                foreach (var topic in some)
                {
                    w.Int8(topicResource);
                    w.String(topic);
                    w.Int32(-1); // all
                }
                w.Bool(false); // synonyms
            }, cancellationToken), cancellationToken).ConfigureAwait(false);

            var r = new KafkaResponseReader(answer);
            r.Int32(); // throttle time
            for (var i = r.Count(); i > 0; i--)
            {
                var error = r.Int16();
                r.String(); // message
                r.Int8(); // resource type
                var topic = r.String() ?? "";
                var set = new Dictionary<string, string>(StringComparer.Ordinal);
                for (var c = r.Count(); c > 0; c--)
                {
                    var name = r.String() ?? "";
                    var value = r.String();
                    r.Bool(); // read-only
                    var source = r.Int8();
                    r.Bool(); // sensitive
                    for (var s = r.Count(); s > 0; s--)
                    {
                        r.String();
                        r.String();
                        r.Int8();
                    }
                    if (source == setOnTheTopic && value is not null)
                        set[name] = value;
                }
                if (error == 0)
                    configs[topic] = set;
            }
        }
        return configs;
    }

    /// <summary>The consumer groups of the remote cluster; each of its brokers names those it coordinates.</summary>
    public async Task<IReadOnlyList<string>> GroupsAsync(CancellationToken cancellationToken)
    {
        var brokers = _metadata?.Brokers.Values ?? [];
        var answers = await Task.WhenAll(brokers.Select(broker =>
            AskAsync(broker, AdminLane, RemoteApi.ListGroups, 2, static _ => { }, cancellationToken))).ConfigureAwait(false);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var answer in answers)
        {
            var r = new KafkaResponseReader(answer);
            r.Int32(); // throttle time
            if (r.Int16() is not 0 and var error)
                throw new RemoteErrorException("to list its groups", error);
            for (var i = r.Count(); i > 0; i--)
            {
                var group = r.String() ?? "";
                // Connect's workers and share groups are groups too, but have no offsets of a consumer's.
                if (r.String() is "consumer" or "")
                    groups.Add(group);
            }
        }
        return [.. groups];
    }

    /// <summary>The offsets a group has committed in the remote cluster.</summary>
    public async Task<IReadOnlyDictionary<(string Topic, int Partition), long>> GroupOffsetsAsync(string group, CancellationToken cancellationToken)
    {
        var located = await AskAnyAsync(broker => AskAsync(broker, AdminLane, RemoteApi.FindCoordinator, 2, w =>
        {
            w.String(group);
            w.Int8(0); // of a group
        }, cancellationToken), cancellationToken).ConfigureAwait(false);
        var coordinator = ReadCoordinator(located);

        var answer = await AskAsync(coordinator, AdminLane, RemoteApi.OffsetFetch, 5, w =>
        {
            w.String(group);
            w.Int32(-1); // every topic
        }, cancellationToken).ConfigureAwait(false);
        return ReadGroupOffsets(answer);
    }

    private static RemoteEndpoint ReadCoordinator(ReadOnlyMemory<byte> answer)
    {
        var r = new KafkaResponseReader(answer);
        r.Int32(); // throttle time
        var error = r.Int16();
        var reason = r.String();
        if (error != 0)
            throw new RemoteErrorException("to name a group's coordinator", error, reason);
        r.Int32(); // node
        return new RemoteEndpoint(r.String() ?? "", r.Int32());
    }

    private static Dictionary<(string, int), long> ReadGroupOffsets(ReadOnlyMemory<byte> answer)
    {
        var r = new KafkaResponseReader(answer);
        r.Int32(); // throttle time
        var offsets = new Dictionary<(string, int), long>();
        for (var t = r.Count(); t > 0; t--)
        {
            var topic = r.String() ?? "";
            for (var p = r.Count(); p > 0; p--)
            {
                var index = r.Int32();
                var offset = r.Int64();
                r.Int32(); // leader epoch
                r.String(); // metadata
                if (r.Int16() == 0 && offset >= 0)
                    offsets[(topic, index)] = offset;
            }
        }
        return r.Int16() is not 0 and var error ? throw new RemoteErrorException("a group's offsets", error) : offsets;
    }

    /// <summary>Every access rule of the remote cluster.</summary>
    public async Task<IReadOnlyList<RemoteAcl>> AclsAsync(CancellationToken cancellationToken)
    {
        const sbyte any = 1;
        var answer = await AskAnyAsync(broker => AskAsync(broker, AdminLane, RemoteApi.DescribeAcls, 1, static w =>
        {
            w.Int8(any); // resource type
            w.String(null);
            w.Int8(any); // pattern type
            w.String(null); // principal
            w.String(null); // host
            w.Int8(any); // operation
            w.Int8(any); // permission
        }, cancellationToken), cancellationToken).ConfigureAwait(false);

        var r = new KafkaResponseReader(answer);
        r.Int32(); // throttle time
        var error = r.Int16();
        var reason = r.String();
        if (error != 0)
            throw new RemoteErrorException("to describe its ACLs", error, reason);
        var acls = new List<RemoteAcl>();
        for (var i = r.Count(); i > 0; i--)
        {
            var type = r.Int8();
            var name = r.String() ?? "";
            var pattern = r.Int8();
            for (var a = r.Count(); a > 0; a--)
                acls.Add(new RemoteAcl(type, name, pattern, r.String() ?? "", r.String() ?? "", r.Int8(), r.Int8()));
        }
        return acls;
    }

    private static void WriteByTopic<T>(
        KafkaRequestWriter w, IEnumerable<T> partitions, Func<T, string> topicOf, Action<KafkaRequestWriter, T> write)
    {
        // In the order given: what stands first is served first where an answer is full.
        var topics = partitions.GroupBy(topicOf, StringComparer.Ordinal).ToList();
        w.Int32(topics.Count);
        foreach (var topic in topics)
        {
            w.String(topic.Key);
            w.Int32(topic.Count());
            foreach (var partition in topic)
                write(w, partition);
        }
    }

    // The brokers the metadata names, then those the link was given: the cluster may have moved away from either.
    private async Task<T> AskAnyAsync<T>(Func<RemoteEndpoint, Task<T>> ask, CancellationToken cancellationToken)
    {
        Exception? last = null;
        foreach (var broker in (_metadata?.Brokers.Values ?? []).Concat(_bootstrap).Distinct())
        {
            try
            {
                return await ask(broker).ConfigureAwait(false);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not RemoteErrorException && !_disposed)
            {
                last = ex;
            }
        }
        throw last ?? new InvalidOperationException("The cluster link names no bootstrap server");
    }

    private async Task<ReadOnlyMemory<byte>> AskAsync(
        RemoteEndpoint broker, string lane, short apiKey, short version, Action<KafkaRequestWriter> write,
        CancellationToken cancellationToken, TimeSpan waits = default)
    {
        var connection = await ConnectionAsync(broker, lane, cancellationToken).ConfigureAwait(false);
        return await connection.AskAsync(apiKey, version, write, waits, cancellationToken).ConfigureAwait(false);
    }

    private async Task<RemoteConnection> ConnectionAsync(RemoteEndpoint broker, string lane, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var slot = _connections.GetOrAdd((broker, lane), static _ => new Slot());
        if (slot.Connection is { IsUsable: true } usable)
            return usable;

        await slot.Opening.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (slot.Connection is { IsUsable: true } opened)
                return opened;
            if (slot.Connection is { } broken)
            {
                slot.Connection = null;
                await broken.DisposeAsync().ConfigureAwait(false);
            }

            var connection = await RemoteConnection.OpenAsync(transport, broker, config, cancellationToken).ConfigureAwait(false);
            slot.Connection = connection;
            if (_disposed)
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                throw new ObjectDisposedException(nameof(RemoteCluster));
            }
            return connection;
        }
        finally
        {
            slot.Opening.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        _disposed = true;
        foreach (var slot in _connections.Values)
        {
            if (slot.Connection is { } connection)
                await connection.DisposeAsync().ConfigureAwait(false);
        }
        _connections.Clear();
    }

    private sealed class Slot
    {
        public SemaphoreSlim Opening { get; } = new(1, 1);

        public volatile RemoteConnection? Connection;
    }
}
