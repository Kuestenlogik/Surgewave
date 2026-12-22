using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.GeoReplication;

/// <summary>A planned promotion of a mirror topic waits for the fetch that finds nothing left to copy (#332).</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class MirrorPromotionWaitsForTheLagTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task TheTopicIsPromotedWithTheFetchThatCaughtUp()
    {
        var ct = TestContext.Current.CancellationToken;
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        long highWatermark = 10;
        var remote = AnswerFetchesAsync(listener, () => Interlocked.Read(ref highWatermark), stop.Token);

        using var logs = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-mirror-promotion-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory());
        await using var link = new ClusterLink(
            new ClusterLinkConfig
            {
                LinkId = "link-1",
                RemoteBootstrapServers = $"127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}",
                FetchIntervalMs = 5,
                FetcherThreads = 1,
            },
            new Kuestenlogik.Surgewave.Transport.Tcp.TcpPeerTransport(), NullLogger.Instance);
        await link.ConnectAsync(ct);
        var mirrors = new MirrorTopicManager(logs, NullLogger.Instance);
        await mirrors.CreateMirrorTopicAsync("link-1", "orders", 1);
        var partition = new TopicPartition { Topic = "orders", Partition = 0 };
        await using var fetcher = new GeoReplicaFetcher(link, logs, metrics: null, NullLogger.Instance);

        var fetched = fetcher.LagChanged;
        fetcher.AddPartitions([partition]);
        await fetcher.StartAsync(ct);
        await fetched.WaitAsync(Bound, ct);
        Assert.Equal(10, fetcher.GetLag(partition));

        var promotion = mirrors.PromoteMirrorTopicAsync("orders", fetcher, TimeSpan.FromMinutes(10), ct);
        await fetcher.LagChanged.WaitAsync(Bound, ct);
        await fetcher.LagChanged.WaitAsync(Bound, ct);
        Assert.False(promotion.IsCompleted);
        Assert.True(mirrors.IsReadOnly("orders"));

        Interlocked.Exchange(ref highWatermark, 0);

        Assert.True(await promotion.WaitAsync(Bound, ct));
        Assert.False(mirrors.IsReadOnly("orders"));
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<Exception>(() => remote);
    }

    // The remote cluster: every fetch finds no records, and the high watermark given.
    private static async Task AnswerFetchesAsync(TcpListener listener, Func<long> highWatermark, CancellationToken ct)
    {
        using var client = await listener.AcceptTcpClientAsync(ct);
        var stream = client.GetStream();
        var size = new byte[4];
        while (true)
        {
            await stream.ReadExactlyAsync(size, ct);
            await stream.ReadExactlyAsync(new byte[BinaryPrimitives.ReadInt32BigEndian(size)], ct);

            // Correlation id, throttle time, error, session; one topic without a name with one partition: its index,
            // error, high watermark, last stable and log start offset, no aborted transactions, no preferred replica,
            // no records.
            var answer = new byte[4 + 14 + 4 + 2 + 4 + 4 + 2 + 24 + 12];
            BinaryPrimitives.WriteInt32BigEndian(answer, answer.Length - 4);
            BinaryPrimitives.WriteInt32BigEndian(answer.AsSpan(18), 1);
            BinaryPrimitives.WriteInt32BigEndian(answer.AsSpan(24), 1);
            BinaryPrimitives.WriteInt64BigEndian(answer.AsSpan(34), highWatermark());
            await stream.WriteAsync(answer, ct);
        }
    }
}
