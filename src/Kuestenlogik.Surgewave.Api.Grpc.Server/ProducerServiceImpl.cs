using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server;

/// <summary>
/// gRPC ProducerService implementation. A record goes to the leader of its partition, whichever broker is asked (#335).
/// </summary>
public class ProducerServiceImpl : ProducerService.ProducerServiceBase
{
    private readonly IPayloadProducer _producer;

    /// <summary>Creates the service over the broker's produce path.</summary>
    public ProducerServiceImpl(IPayloadProducer producer)
    {
        _producer = producer;
    }

    /// <inheritdoc/>
    public override async Task<ProduceResponse> Produce(ProduceRequest request, ServerCallContext context)
    {
        try
        {
            var record = request.Record;
            var result = await _producer.ProduceAsync(
                new PayloadRecord
                {
                    Topic = request.Topic,
                    // A client without a choice of its own sends -1, as GrpcProducer does: the key decides then.
                    Partition = request.Partition >= 0 ? request.Partition : null,
                    Key = record?.Key?.ToByteArray() ?? [],
                    Value = record?.Value?.ToByteArray() ?? [],
                    Headers = record?.Headers != null ? HeaderSerializer.Serialize(record.Headers) : [],
                    Timestamp = record?.Timestamp > 0 ? record.Timestamp : null,
                },
                context.CancellationToken);

            return new ProduceResponse
            {
                Topic = request.Topic,
                Partition = result.Partition,
                Offset = result.Offset,
                Timestamp = result.Timestamp,
                Status = result.IsAppended
                    ? ResponseStatusFactory.Success
                    : ResponseStatusFactory.Error(ErrorCodeOf(result.Status), result.Describe(request.Topic))
            };
        }
        catch (Exception ex)
        {
            return new ProduceResponse
            {
                Topic = request.Topic,
                Partition = request.Partition,
                Offset = -1,
                Status = ResponseStatusFactory.FromException(ex)
            };
        }
    }

    private static ErrorCode ErrorCodeOf(PayloadProduceStatus status) => status switch
    {
        PayloadProduceStatus.UnknownTopic or PayloadProduceStatus.UnknownPartition => ErrorCode.UnknownTopicOrPartition,
        PayloadProduceStatus.NotLeader => ErrorCode.NotLeaderForPartition,
        PayloadProduceStatus.InvalidRecord => ErrorCode.InvalidRecord,
        PayloadProduceStatus.TooLarge => ErrorCode.MessageTooLarge,
        PayloadProduceStatus.ReadOnlyTopic => ErrorCode.InvalidRequest,
        _ => ErrorCode.Unknown,
    };

    /// <inheritdoc/>
    public override async Task<ProduceBatchResponse> ProduceBatch(
        IAsyncStreamReader<ProduceRequest> requestStream,
        ServerCallContext context)
    {
        var responses = new List<ProduceResponse>();
        int total = 0;
        int successful = 0;
        int failed = 0;

        await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
        {
            total++;
            var response = await Produce(request, context);
            responses.Add(response);

            if (response.Status?.ErrorCode == ErrorCode.None)
                successful++;
            else
                failed++;
        }

        return new ProduceBatchResponse
        {
            TotalRecords = total,
            SuccessfulRecords = successful,
            FailedRecords = failed,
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
