using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A ShareFetch from version 1 on names the most records it wants, and that number is not negative.
/// </summary>
/// <remarks>
/// A negative MaxRecords was taken for "none given" and became 100. Kafka answers INVALID_REQUEST, and so does this
/// broker: before it asks the coordinator, which is why none is needed here.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class ShareFetchMaxRecordsTests
{
    [Fact]
    public async Task ANegativeMaxRecordsIsRefused()
    {
        var handler = new ShareGroupApiHandler(coordinator: null!, NullLogger<ShareGroupApiHandler>.Instance);

        var response = (ShareFetchResponse)await handler.HandleAsync(
            new ShareFetchRequest
            {
                ApiKey = ApiKey.ShareFetch,
                ApiVersion = 1,
                CorrelationId = 5,
                ClientId = "c1",
                GroupId = "orders",
                MemberId = Guid.NewGuid().ToString(),
                MaxRecords = -1,
                Topics = [],
                ForgottenTopicsData = [],
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "c1" },
            TestContext.Current.CancellationToken);

        Assert.Equal(ErrorCode.InvalidRequest, response.ErrorCode);
        Assert.Empty(response.Responses);
    }
}
