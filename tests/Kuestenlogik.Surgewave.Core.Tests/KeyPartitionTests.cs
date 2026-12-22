using System.Text;
using Kuestenlogik.Surgewave.Core.Util;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>
/// A key's partition is the one a Kafka producer chooses (#335), by the hashes of Kafka's own <c>UtilsTest</c>.
/// </summary>
public sealed class KeyPartitionTests
{
    [Theory]
    [InlineData("21", -973932308)]
    [InlineData("foobar", -790332482)]
    [InlineData("a-little-bit-long-string", -985981536)]
    [InlineData("a-little-bit-longer-string", -1486304829)]
    [InlineData("lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971)]
    [InlineData("abc", 479470107)]
    public void TheHashIsKafkas(string key, int expected)
    {
        Assert.Equal(unchecked((uint)expected), KeyPartition.Murmur2(Encoding.UTF8.GetBytes(key)));
        Assert.Equal((expected & 0x7fffffff) % 7, KeyPartition.Of(Encoding.UTF8.GetBytes(key), 7));
    }
}
