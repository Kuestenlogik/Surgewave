using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Mapping;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Gateway.Services;

/// <summary>
/// gRPC service implementation for producer operations.
/// Uses Surgewave native client to communicate with the broker.
/// </summary>
public sealed class ProducerGatewayService : ProducerService.ProducerServiceBase
{
    private readonly ClusterRegistry _registry;
    private readonly ILogger<ProducerGatewayService> _logger;

    /// <summary>Creates the producer gateway service.</summary>
    public ProducerGatewayService(
        ClusterRegistry registry,
        ILogger<ProducerGatewayService> logger)
    {
        _registry = registry;
        _logger = logger;
    }

    /// <inheritdoc/>
    public override async Task<ProduceResponse> Produce(ProduceRequest request, ServerCallContext context)
    {
        try
        {
            var client = _registry.GetClient(request.ClusterId);
            var key = request.Record?.Key.ToByteArray();
            var timestamp = GrpcRecords.TimestampOf(request.Record);
            var partition = request.Partition >= 0
                ? request.Partition
                : await PartitionOfKeyAsync(client, request.Topic, key, context.CancellationToken);

            var offset = await client.Messaging.SendMessagesAsync(
                request.Topic,
                partition,
                [new Message(key, request.Record?.Value.ToByteArray() ?? [], GrpcRecords.HeadersOf(request.Record)) { Timestamp = timestamp }],
                context.CancellationToken);

            return new ProduceResponse
            {
                Topic = request.Topic,
                Partition = partition,
                Offset = offset,
                Timestamp = timestamp ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Status = ResponseStatusFactory.Success
            };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to produce message to {Topic}", request.Topic);
            return new ProduceResponse
            {
                Topic = request.Topic,
                Partition = request.Partition,
                Status = GatewayStatus.Of(ex)
            };
        }
    }

    // As on the broker's own API: without a partition the key decides, and without a key it is the first.
    private static async Task<int> PartitionOfKeyAsync(SurgewaveNativeClient client, string topic, byte[]? key, CancellationToken cancellationToken)
    {
        if (key is null or [])
            return 0;
        var description = await client.Topics.DescribeAsync(topic, cancellationToken);
        return KeyPartition.Of(key, description.PartitionCount);
    }

    /// <inheritdoc/>
    public override async Task<ProduceBatchResponse> ProduceBatch(
        IAsyncStreamReader<ProduceRequest> requestStream,
        ServerCallContext context)
    {
        var responses = new List<ProduceResponse>();
        var successCount = 0;
        var failCount = 0;

        await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
        {
            var response = await Produce(request, context);
            responses.Add(response);

            if (response.Status.ErrorCode == ErrorCode.None)
                successCount++;
            else
                failCount++;
        }

        return new ProduceBatchResponse
        {
            TotalRecords = responses.Count,
            SuccessfulRecords = successCount,
            FailedRecords = failCount,
            Responses = { responses }
        };
    }

    /// <inheritdoc/>
    public override async Task ProduceStream(
        IAsyncStreamReader<ProduceRequest> requestStream,
        IServerStreamWriter<ProduceResponse> responseStream,
        ServerCallContext context)
    {
        await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
        {
            var response = await Produce(request, context);
            await responseStream.WriteAsync(response, context.CancellationToken);
        }
    }
}
