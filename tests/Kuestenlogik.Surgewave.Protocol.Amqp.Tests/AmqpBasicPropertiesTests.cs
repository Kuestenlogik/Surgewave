using System.Text;
using Kuestenlogik.Surgewave.Core.Storage;
using Xunit;

namespace Kuestenlogik.Surgewave.Protocol.Amqp.Tests;

/// <summary>
/// The bytes of a message's properties that no client library here writes (#335): a negative decimal as the Java and
/// Python clients write it, a type that does not exist, a list that ends early, and record headers another protocol's
/// producer named as a property.
/// </summary>
public sealed class AmqpBasicPropertiesTests
{
    [Theory]
    [InlineData(0xFFFFFB05u, "-12.75")] // two's complement
    [InlineData(0x800004FBu, "-12.75")] // sign and amount
    [InlineData(0x000004FBu, "12.75")]
    public void ADecimalIsReadAsEitherKindOfClientWritesIt(uint unscaled, string expected) =>
        Assert.Equal([("n", expected)], HeadersOf(Table('D', [2, (byte)(unscaled >> 24), (byte)(unscaled >> 16), (byte)(unscaled >> 8), (byte)unscaled])));

    [Fact]
    public void WhatCannotBeReadIsRefused()
    {
        Assert.Throws<InvalidDataException>(() => HeadersOf(Table('?', [])));
        Assert.Throws<InvalidDataException>(() => HeadersOf(Table('S', [0, 0, 0, 9, 1])));
        // The flag of a content type, and no content type.
        Assert.Throws<InvalidDataException>(() => HeadersOf([0x80, 0x00]));
    }

    [Fact]
    public void ARecordHeaderThatIsNoSuchPropertyIsAnEntryOfTheTable()
    {
        var headers = RecordHeaders.EncodeText([new("amqp.priority", "high"), new("amqp.content-type", "text/plain"), new("amqp.unknown", "x")]);

        var back = HeadersOf(AmqpBasicProperties.FromRecordHeaders(headers, recordTimestamp: 5_000));

        Assert.Equal(
            [("amqp.content-type", "text/plain"), ("amqp.priority", "high"), ("amqp.unknown", "x"), ("amqp.timestamp", "5")],
            back);
    }

    // The property flags with the headers table alone, and in it one entry named n.
    private static byte[] Table(char type, byte[] value) =>
        [0x20, 0x00, 0, 0, 0, (byte)(3 + value.Length), 1, (byte)'n', (byte)type, .. value];

    private static IEnumerable<(string, string)> HeadersOf(byte[] flagsAndProperties) =>
        RecordHeaders.Decode(AmqpBasicProperties.ToRecordHeaders(flagsAndProperties)).Select(h => (h.Key, Encoding.UTF8.GetString(h.Value.Span)));
}
