using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A topic whose last partition would have a log directory name longer than a file name can be is refused when it
/// is asked for: CreateTopics and CreatePartitions answer INVALID_PARTITIONS, as Kafka's controller does.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class LogDirNameLengthTests
{
    [Theory]
    [InlineData(249, 10, false)]      // "name-9": 251
    [InlineData(249, 100_000, false)] // "name-99999": 255
    [InlineData(249, 100_001, true)]  // "name-100000": 256
    [InlineData(253, 10, false)]      // 255
    [InlineData(253, 11, true)]       // "name-10": 256
    public void TheNameOfTheLastPartitionsDirectoryFitsAFileName(int topicNameLength, int partitions, bool refused)
    {
        var message = TopicAdminHandler.LogDirNameTooLong(new string('t', topicNameLength), partitions);

        Assert.Equal(refused, message is not null);
        if (refused)
            Assert.Contains("longer than the max allowed length 255", message, StringComparison.Ordinal);
    }
}
