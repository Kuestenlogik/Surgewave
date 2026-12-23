using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Mapping;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Google.Protobuf;
using CoreTopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.Api.Grpc.Server;

/// <summary>
/// Commits a group's offsets through the group's coordinator (#221): the answer per partition, in the API's error codes —
/// NOT_COORDINATOR when another broker coordinates the group, the member and generation checks of Kafka's OffsetCommit.
/// </summary>
public delegate Task<IReadOnlyList<OffsetCommitOutcome>> CommitOffsetsDelegate(
    string groupId, string? memberId, int generationId, IReadOnlyList<OffsetCommit> offsets, CancellationToken cancellationToken);

/// <summary>One partition's answer to an offset commit.</summary>
public sealed record OffsetCommitOutcome(string Topic, int Partition, ErrorCode Error);

/// <summary>Reads a group's committed offsets through the group's coordinator (#221); -1 where none is committed.</summary>
public delegate IReadOnlyList<OffsetFetchOutcome> FetchOffsetsDelegate(string groupId, IReadOnlyList<Kuestenlogik.Surgewave.Api.Grpc.TopicPartition> partitions);

/// <summary>One partition's committed offset, or why there is none to give.</summary>
public sealed record OffsetFetchOutcome(string Topic, int Partition, long Offset, ErrorCode Error);

/// <summary>The broker that coordinates the group, null when none does right now.</summary>
public delegate BrokerInfo? GroupCoordinatorDelegate(string groupId);

/// <summary>
/// gRPC ConsumerService implementation. It hands out committed records: a read ends before a transaction that is open still,
/// and leaves out those of an aborted one.
/// </summary>
public class ConsumerServiceImpl : ConsumerService.ConsumerServiceBase
{
    private readonly LogManager _logManager;
    private readonly ITransactionOutcomes? _outcomes;
    private readonly CommitOffsetsDelegate? _commitOffsets;
    private readonly FetchOffsetsDelegate? _fetchOffsets;
    private readonly GroupCoordinatorDelegate? _groupCoordinator;

    /// <summary>Creates the service over the broker's log and the functions that handle offsets and groups.</summary>
    public ConsumerServiceImpl(
        LogManager logManager,
        CommitOffsetsDelegate? commitOffsets = null,
        FetchOffsetsDelegate? fetchOffsets = null,
        GroupCoordinatorDelegate? groupCoordinator = null,
        ITransactionOutcomes? outcomes = null)
    {
        _logManager = logManager;
        _outcomes = outcomes;
        _commitOffsets = commitOffsets;
        _fetchOffsets = fetchOffsets;
        _groupCoordinator = groupCoordinator;
    }

    /// <inheritdoc/>
    public override async Task Consume(
        ConsumeRequest request,
        IServerStreamWriter<ConsumeResponse> responseStream,
        ServerCallContext context)
    {
        var topicPartition = new CoreTopicPartition
        {
            Topic = request.Topic,
            Partition = request.Partition
        };

        var log = _logManager.GetLog(topicPartition);
        if (log == null)
        {
            await responseStream.WriteAsync(new ConsumeResponse
            {
                Topic = request.Topic,
                Partition = request.Partition,
                Status = ResponseStatusFactory.TopicNotFound(request.Topic, request.Partition)
            });
            return;
        }

        var currentOffset = StartOf(log, request.Offset);

        var maxRecords = request.MaxRecords > 0 ? request.MaxRecords : 100;
        var maxWaitMs = request.MaxWaitMs > 0 ? request.MaxWaitMs : 5000;

        try
        {
            while (!context.CancellationToken.IsCancellationRequested)
            {
                var response = await ReadAsync(log, currentOffset, maxRecords, context.CancellationToken);
                if (response.NextOffset == currentOffset)
                {
                    await Task.Delay(Math.Min(100, maxWaitMs), context.CancellationToken);
                    continue;
                }

                currentOffset = response.NextOffset;
                if (response.Answer.Records.Count > 0)
                    await responseStream.WriteAsync(response.Answer, context.CancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Client disconnected
        }
    }

    /// <inheritdoc/>
    public override async Task<FetchResponse> Fetch(FetchRequest request, ServerCallContext context)
    {
        var response = new FetchResponse();

        foreach (var partition in request.Partitions)
        {
            var topicPartition = new CoreTopicPartition
            {
                Topic = partition.Topic,
                Partition = partition.Partition
            };

            var log = _logManager.GetLog(topicPartition);
            var result = new PartitionFetchResult
            {
                Topic = partition.Topic,
                Partition = partition.Partition
            };

            if (log == null)
            {
                result.Status = ResponseStatusFactory.TopicNotFound(partition.Topic, partition.Partition);
                response.Results.Add(result);
                continue;
            }

            var maxBytes = partition.MaxBytes > 0 ? partition.MaxBytes : request.MaxBytes > 0 ? request.MaxBytes : MaxBytes;
            var read = await LogRecords.ReadCommittedAsync(log, StartOf(log, partition.Offset), maxBytes, _outcomes, context.CancellationToken);

            result.HighWatermark = log.HighWatermark;
            result.Status = ResponseStatusFactory.Success;

            result.NextOffset = read.NextOffset;
            result.Records.AddRange(read.Records.Select(ToRecord));

            response.Results.Add(result);
        }

        return response;
    }

    /// <inheritdoc/>
    public override async Task<CommitResponse> Commit(CommitRequest request, ServerCallContext context)
    {
        var response = new CommitResponse();

        if (_commitOffsets == null)
        {
            foreach (var offset in request.Offsets)
            {
                response.Results.Add(new OffsetCommitResult
                {
                    Topic = offset.Topic,
                    Partition = offset.Partition,
                    Status = ResponseStatusFactory.CoordinatorNotAvailable("Offset storage not configured")
                });
            }
            return response;
        }

        var outcomes = await _commitOffsets(
            request.ConsumerGroup, string.IsNullOrEmpty(request.MemberId) ? null : request.MemberId,
            request.HasGenerationId ? request.GenerationId : -1, [.. request.Offsets], context.CancellationToken);
        foreach (var outcome in outcomes)
        {
            response.Results.Add(new OffsetCommitResult
            {
                Topic = outcome.Topic,
                Partition = outcome.Partition,
                Status = StatusOf(outcome.Error),
            });
        }
        if (outcomes.Any(o => o.Error == ErrorCode.NotCoordinator) && _groupCoordinator?.Invoke(request.ConsumerGroup) is { } coordinator)
            response.Coordinator = coordinator;
        return response;
    }

    /// <inheritdoc/>
    public override Task<FetchOffsetsResponse> FetchOffsets(FetchOffsetsRequest request, ServerCallContext context)
    {
        var response = new FetchOffsetsResponse();
        if (_fetchOffsets == null)
        {
            foreach (var partition in request.Partitions)
            {
                response.Results.Add(new OffsetFetchResult
                {
                    Topic = partition.Topic,
                    Partition = partition.Partition,
                    Offset = -1,
                    Status = ResponseStatusFactory.CoordinatorNotAvailable("Offset storage not configured")
                });
            }
            return Task.FromResult(response);
        }

        var outcomes = _fetchOffsets(request.ConsumerGroup, [.. request.Partitions]);
        foreach (var outcome in outcomes)
        {
            response.Results.Add(new OffsetFetchResult
            {
                Topic = outcome.Topic,
                Partition = outcome.Partition,
                Offset = outcome.Offset,
                Status = StatusOf(outcome.Error),
            });
        }
        if (outcomes.Any(o => o.Error == ErrorCode.NotCoordinator) && _groupCoordinator?.Invoke(request.ConsumerGroup) is { } coordinator)
            response.Coordinator = coordinator;
        return Task.FromResult(response);
    }

    private static ResponseStatus StatusOf(ErrorCode error) => error switch
    {
        ErrorCode.None => ResponseStatusFactory.Success,
        ErrorCode.NotCoordinator => ResponseStatusFactory.Error(error, "Another broker coordinates the group; ask the coordinator in this response"),
        ErrorCode.CoordinatorLoadInProgress => ResponseStatusFactory.Error(error, "The group's coordinator is still reading its offsets; retry"),
        ErrorCode.CoordinatorNotAvailable => ResponseStatusFactory.CoordinatorNotAvailable("No broker coordinates the group right now; retry"),
        _ => ResponseStatusFactory.Error(error, $"The group's coordinator refused: {error}"),
    };

    /// <inheritdoc/>
    public override Task<ListOffsetsResponse> ListOffsets(ListOffsetsRequest request, ServerCallContext context)
    {
        var response = new ListOffsetsResponse();

        foreach (var partition in request.Partitions)
        {
            var topicPartition = new CoreTopicPartition
            {
                Topic = partition.Topic,
                Partition = partition.Partition
            };

            var log = _logManager.GetLog(topicPartition);
            var result = new OffsetResult
            {
                Topic = partition.Topic,
                Partition = partition.Partition
            };

            if (log == null)
            {
                result.Status = ResponseStatusFactory.Error(ErrorCode.UnknownTopicOrPartition, "");
            }
            else
            {
                result.Offset = partition.Timestamp switch
                {
                    -1 => log.HighWatermark,
                    -2 => log.LogStartOffset,
                    < 0 => log.LogStartOffset,
                    var timestamp => log.FindOffsetByTimestamp(timestamp) ?? log.HighWatermark,
                };
                result.Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                result.Status = ResponseStatusFactory.Success;
            }

            response.Results.Add(result);
        }

        return Task.FromResult(response);
    }

    /// <inheritdoc/>
    public override Task<SubscribeResponse> Subscribe(SubscribeRequest request, ServerCallContext context)
    {
        var response = new SubscribeResponse
        {
            Status = ResponseStatusFactory.Success
        };

        foreach (var topic in request.Topics)
        {
            var metadata = _logManager.GetTopicMetadata(topic);
            if (metadata != null)
            {
                for (int i = 0; i < metadata.PartitionCount; i++)
                {
                    response.AssignedPartitions.Add(new TopicPartition
                    {
                        Topic = topic,
                        Partition = i
                    });
                }
            }
        }

        return Task.FromResult(response);
    }

    /// <inheritdoc/>
    public override Task<UnsubscribeResponse> Unsubscribe(UnsubscribeRequest request, ServerCallContext context)
    {
        return Task.FromResult(new UnsubscribeResponse
        {
            Status = ResponseStatusFactory.Success
        });
    }

    /// <summary>
    /// Bidirectional streaming consume with flow control.
    /// Client sends control messages (START, PAUSE, RESUME, ACK, SEEK) to manage consumption.
    /// </summary>
    public override async Task ConsumeStream(
        IAsyncStreamReader<ConsumeStreamControl> requestStream,
        IServerStreamWriter<ConsumeResponse> responseStream,
        ServerCallContext context)
    {
        // Where the stream reads. What the client says replaces it, so that a read under way knows that it is out of date.
        var position = new StreamPosition("", 0, 0, 100, 5000, reads: false);

        // Background task for reading control messages
        var controlTask = Task.Run(async () =>
        {
            await foreach (var control in requestStream.ReadAllAsync(context.CancellationToken))
            {
                switch (control.Type)
                {
                    case ConsumeStreamControl.Types.ControlType.Start:
                        Volatile.Write(ref position, new StreamPosition(
                            control.Topic, control.Partition, control.Offset,
                            control.MaxRecords > 0 ? control.MaxRecords : 100, control.MaxWaitMs > 0 ? control.MaxWaitMs : 5000, reads: true));
                        break;

                    case ConsumeStreamControl.Types.ControlType.Pause:
                        Change(now => now.Reading(false));
                        break;

                    case ConsumeStreamControl.Types.ControlType.Resume:
                        Change(now => now.Reading(true));
                        break;

                    case ConsumeStreamControl.Types.ControlType.Ack:
                        // What was sent beyond it is on its way and not sent again.
                        Change(now => control.Offset >= now.Offset ? now.At(control.Offset + 1) : now);
                        break;

                    case ConsumeStreamControl.Types.ControlType.Seek:
                        Change(now => now.At(control.Offset));
                        break;
                }
            }
        });

        try
        {
            while (!context.CancellationToken.IsCancellationRequested)
            {
                var now = Volatile.Read(ref position);
                if (!now.Reads)
                {
                    await Task.Delay(50, context.CancellationToken);
                    continue;
                }

                var log = _logManager.GetLog(new CoreTopicPartition { Topic = now.Topic, Partition = now.Partition });
                if (log == null)
                {
                    await responseStream.WriteAsync(new ConsumeResponse
                    {
                        Topic = now.Topic,
                        Partition = now.Partition,
                        Status = ResponseStatusFactory.TopicNotFound(now.Topic, now.Partition)
                    }, context.CancellationToken);
                    await Task.Delay(1000, context.CancellationToken);
                    continue;
                }

                var start = StartOf(log, now.Offset);
                var response = await ReadAsync(log, start, now.MaxRecords, context.CancellationToken);
                if (response.NextOffset == start && start == now.Offset)
                {
                    await Task.Delay(Math.Min(100, now.MaxWaitMs), context.CancellationToken);
                    continue;
                }

                // Sent only if the client did not say otherwise meanwhile.
                if (Interlocked.CompareExchange(ref position, now.At(response.NextOffset), now) == now
                    && response.Answer.Records.Count > 0)
                    await responseStream.WriteAsync(response.Answer, context.CancellationToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Client disconnected or cancelled
        }
        finally
        {
            // Wait for control task to complete
            try
            {
                await controlTask;
            }
            catch (OperationCanceledException)
            {
                // Expected
            }
        }

        void Change(Func<StreamPosition, StreamPosition> change)
        {
            StreamPosition before;
            do
                before = Volatile.Read(ref position);
            while (Interlocked.CompareExchange(ref position, change(before), before) != before);
        }
    }

    private const int MaxBytes = 1024 * 1024;

    /// <summary>The offset a client means: -1 is the end of the log, -2 its start.</summary>
    private static long StartOf(IPartitionLog log, long offset) => offset switch
    {
        -1 => log.HighWatermark,
        -2 => log.LogStartOffset,
        _ => offset,
    };

    /// <summary>Reads up to so many committed records, and says where to go on: past records that are none of the client's too.</summary>
    private async Task<(ConsumeResponse Answer, long NextOffset)> ReadAsync(
        IPartitionLog log, long offset, int maxRecords, CancellationToken cancellationToken)
    {
        var read = await LogRecords.ReadCommittedAsync(log, offset, MaxBytes, _outcomes, cancellationToken);
        var answer = new ConsumeResponse
        {
            Topic = log.TopicPartition.Topic,
            Partition = log.TopicPartition.Partition,
            HighWatermark = log.HighWatermark,
            Status = ResponseStatusFactory.Success,
        };
        answer.Records.AddRange(read.Records.Take(maxRecords).Select(ToRecord));
        return (answer, read.Records.Count > maxRecords ? read.Records[maxRecords].Offset : read.NextOffset);
    }

    private static Record ToRecord(Message message) => GrpcRecords.Create(
        message.Offset, message.Timestamp, message.Key.Span, message.Value.Span, message.Headers.Span);

    /// <summary>Where a stream reads on, and whether it does. Each change is a new one, and they are told apart by reference.</summary>
    private sealed class StreamPosition(string topic, int partition, long offset, int maxRecords, int maxWaitMs, bool reads)
    {
        public string Topic => topic;
        public int Partition => partition;
        public long Offset => offset;
        public int MaxRecords => maxRecords;
        public int MaxWaitMs => maxWaitMs;
        public bool Reads => reads;

        public StreamPosition At(long next) => new(topic, partition, next, maxRecords, maxWaitMs, reads);
        public StreamPosition Reading(bool on) => new(topic, partition, offset, maxRecords, maxWaitMs, on && topic.Length > 0);
    }
}
