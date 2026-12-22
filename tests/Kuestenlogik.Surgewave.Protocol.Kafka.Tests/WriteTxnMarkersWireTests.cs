using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Kafka.Tests;

/// <summary>
/// WriteTxnMarkers 1 is what a broker sends to one that does not speak the native inter-broker protocol, which is a
/// Surgewave broker before v0.4.0. Its layout is that broker's and not Kafka's, so no schema holds it (#327).
/// </summary>
public sealed class WriteTxnMarkersWireTests
{
    [Fact]
    public void Version1HasTheCoordinatorEpochWhereOlderBrokersReadIt()
    {
        var bytes = Written(version: 1);

        // The marker follows its array's length: producer id, producer epoch, coordinator epoch, result.
        var marker = bytes.AsSpan(bytes.AsSpan().IndexOf(s_producerId));
        Assert.Equal(7, BinaryPrimitives.ReadInt16BigEndian(marker[8..]));
        Assert.Equal(42, BinaryPrimitives.ReadInt32BigEndian(marker[10..]));
        Assert.Equal(1, marker[14]);
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(2, 2)]
    public void AMarkerIsReadAsItWasWritten(short version, sbyte transactionVersion)
    {
        var parsed = Assert.IsType<WriteTxnMarkersRequest>(new KafkaProtocolHandler().ParseRequest(Written(version)));

        var marker = Assert.Single(parsed.Markers);
        Assert.Equal(ProducerId, marker.ProducerId);
        Assert.Equal(7, marker.ProducerEpoch);
        Assert.Equal(42, marker.CoordinatorEpoch);
        Assert.True(marker.TransactionResult);
        Assert.Equal(transactionVersion, marker.TransactionVersion);
        var topic = Assert.Single(marker.Topics);
        Assert.Equal("orders", topic.Topic);
        Assert.Equal([0, 3], topic.PartitionIndexes);
    }

    private const long ProducerId = 0x1122334455667788;

    private static readonly byte[] s_producerId = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];

    private static byte[] Written(short version)
    {
        var writer = new KafkaProtocolWriter();
        new WriteTxnMarkersRequest
        {
            ApiKey = ApiKey.WriteTxnMarkers,
            ApiVersion = version,
            CorrelationId = 1,
            ClientId = "c",
            Markers =
            [
                new WriteTxnMarkersRequest.MarkerEntry
                {
                    ProducerId = ProducerId,
                    ProducerEpoch = 7,
                    CoordinatorEpoch = 42,
                    TransactionResult = true,
                    TransactionVersion = 2,
                    Topics = [new WriteTxnMarkersRequest.TopicPartition { Topic = "orders", PartitionIndexes = [0, 3] }],
                },
            ],
        }.WriteTo(writer);
        return writer.ToArray();
    }
}
