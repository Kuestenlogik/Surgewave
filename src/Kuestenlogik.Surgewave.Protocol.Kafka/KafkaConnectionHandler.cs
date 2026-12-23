using System.Buffers;
using System.Net;
using System.Threading.Channels;
using Kuestenlogik.Surgewave.Broker;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// Kafka wire-protocol connection handler (#59 b5). Owns the complete Kafka request/response
/// loop that previously lived inline in <c>SurgewaveBroker</c>: a channel-split reader/processor
/// pipeline (network read overlaps request processing), zero-copy <see cref="System.IO.Pipelines.PipeReader"/>
/// framing on the read side and <see cref="System.IO.Pipelines.PipeWriter"/> batching on the write
/// side, an <c>ArrayPool</c>-rented body buffer per request, and an O(1) FrozenDictionary dispatch
/// (<see cref="RequestDispatcher"/>) to a single <see cref="IKafkaRequestHandler"/>. The lift is
/// verbatim — no new virtualization or allocation on the hot path. Registered as the catch-all
/// <see cref="IConnectionHandler"/> (<see cref="Order"/> = <see cref="int.MaxValue"/>,
/// <see cref="CanHandle"/> = <c>true</c>) so it claims any connection no more specific handler wanted.
/// </summary>
public sealed class KafkaConnectionHandler : IConnectionHandler
{
    // Volatile: the embedded runtime hot-adds the inter-broker handler once cluster components
    // exist (#69). The frozen map can't be mutated in place, so AddHandler publishes a fresh
    // dispatcher and in-flight dispatches keep using the old one until their next request.
    private volatile RequestDispatcher _dispatcher;
    private readonly IBrokerMetrics? _metrics;
    private readonly int _pipelineDepth;
    private readonly ILogger<KafkaConnectionHandler> _logger;
    private readonly KafkaAuthorization _authorization;

    /// <summary>Creates the handler that serves the Kafka connections of the broker.</summary>
    public KafkaConnectionHandler(
        IEnumerable<IKafkaRequestHandler> handlers,
        int pipelineDepth,
        IBrokerMetrics? metrics,
        ILogger<KafkaConnectionHandler> logger,
        ILogger<RequestDispatcher>? dispatcherLogger = null)
        : this(handlers, pipelineDepth, metrics, logger, dispatcherLogger, KafkaAuthorization.None)
    {
    }

    internal KafkaConnectionHandler(
        IEnumerable<IKafkaRequestHandler> handlers,
        int pipelineDepth,
        IBrokerMetrics? metrics,
        ILogger<KafkaConnectionHandler> logger,
        ILogger<RequestDispatcher>? dispatcherLogger,
        KafkaAuthorization authorization)
    {
        _authorization = authorization;
        _dispatcher = new RequestDispatcher(handlers, dispatcherLogger);
        _pipelineDepth = pipelineDepth <= 0 ? 1 : pipelineDepth;
        _metrics = metrics;
        _logger = logger;
    }

    /// <summary>Catch-all: Kafka claims connections only after all specific handlers declined.</summary>
    public int Order => int.MaxValue;

    /// <summary>The Kafka framing prefix IS the request size header, so any peeked bytes are accepted.</summary>
    public bool CanHandle(ReadOnlySpan<byte> magic) => true;

    /// <summary>
    /// Hot-add a request handler after construction, rebuilding the frozen dispatcher. Used by the
    /// embedded runtime to register the inter-broker handler (LeaderAndIsr / StopReplica /
    /// UpdateMetadata / AlterPartition) once the cluster components exist (#69). In the DI host path
    /// every handler is registered up-front, so this is not called there.
    /// </summary>
    public void AddHandler(IKafkaRequestHandler handler)
        => _dispatcher = _dispatcher.WithAdditionalHandler(handler);

    /// <summary>Whether a handler is registered for the API.</summary>
    public bool HasHandler(ApiKey apiKey) => _dispatcher.HasHandler(apiKey);

    /// <summary>The APIs ApiVersions offers that no handler serves: none, in a broker that is put together right (#249).</summary>
    public IReadOnlyList<ApiKey> OfferedWithoutHandler()
        => [.. ProtocolVersions.Advertised.Select(range => range.ApiKey).Where(api => !HasHandler(api))];

    /// <summary>Says in the log which APIs are offered and not served. For a host, once every handler is there.</summary>
    public void WarnAboutUnservedApis()
    {
        if (OfferedWithoutHandler() is { Count: > 0 } apis)
            Log.OfferedWithoutHandler(_logger, string.Join(", ", apis));
    }

    /// <inheritdoc/>
    public Task HandleConnectionAsync(
        Stream stream,
        ReadOnlyMemory<byte> magic,
        ConnectionContext context,
        CancellationToken cancellationToken)
        => HandleKafkaConnectionAsync(
            stream, magic.ToArray(), new ConnectionState(context.ClientHost, context.Listener), context.Endpoint, context.Draining, cancellationToken);

    private async Task HandleKafkaConnectionAsync(
        Stream stream,
        byte[] initialBytes,
        ConnectionState connectionState,
        EndPoint? endpoint,
        CancellationToken draining,
        CancellationToken cancellationToken)
    {
        // Channel-based pipeline: reader task reads ahead while processor handles current request.
        // This reduces latency by overlapping network I/O with request processing.
        // Requests are processed in order (SingleReader) to maintain partition ordering guarantees.
        var requestChannel = Channel.CreateBounded<PendingKafkaRequest>(new BoundedChannelOptions(_pipelineDepth)
        {
            SingleWriter = true,
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait
        });

        // PipeWriter batches response writes — same as PipeReader batches reads.
        // minimumBufferSize: 4096 keeps small responses in a single buffer segment.
        var pipeWriter = System.IO.Pipelines.PipeWriter.Create(stream,
            new System.IO.Pipelines.StreamPipeWriterOptions(minimumBufferSize: 4096));

        // Start reader and processor as concurrent tasks. The reader has a token of its own: it reads for as long
        // as the processor answers.
        // It also stops when the broker does (#256): no further request is read, the processor answers what was
        // read, and the connection ends.
        using var readerStop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, draining);
        var readerTask = ReadKafkaRequestsAsync(stream, initialBytes, requestChannel.Writer, endpoint, readerStop.Token);
        var processorTask = ProcessKafkaRequestsAsync(pipeWriter, connectionState, requestChannel.Reader, endpoint, cancellationToken);

        // Wait for either to complete (reader finishes on disconnect, processor on channel completion)
        var first = await Task.WhenAny(readerTask, processorTask);

        // Ensure channel is completed so processor can drain and exit
        requestChannel.Writer.TryComplete();

        // A processor that ended before the reader ended on a request it could not answer. No request after it
        // can be answered either — a Kafka client takes answers in the order of its requests — so the reader
        // stops and the caller closes the connection (#281).
        if (first == processorTask)
        {
            await readerStop.CancelAsync();
        }

        // Wait for both to finish
        try { await Task.WhenAll(readerTask, processorTask); }
        catch (OperationCanceledException) { /* Expected on shutdown */ }
    }

    /// <summary>
    /// Reader task: reads Kafka requests from PipeReader and enqueues them into the channel.
    /// PipeReader batches socket reads internally (65KB buffer), reducing syscalls by 10x+
    /// compared to the previous ReadExactlyAsync approach.
    /// </summary>
    private async Task ReadKafkaRequestsAsync(
        Stream stream,
        byte[] initialBytes,
        ChannelWriter<PendingKafkaRequest> writer,
        EndPoint? endpoint,
        CancellationToken cancellationToken)
    {
        using var prefixedStream = new PrefixedStream(stream, initialBytes);
        var pipeReader = System.IO.Pipelines.PipeReader.Create(prefixedStream,
            new System.IO.Pipelines.StreamPipeReaderOptions(bufferSize: 65536, minimumReadSize: 4));

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                Log.WaitingForRequest(_logger, endpoint);

                // Read at least 4 bytes for the Kafka message size prefix
                var readResult = await pipeReader.ReadAtLeastAsync(4, cancellationToken);
                if (readResult.IsCompleted && readResult.Buffer.Length < 4)
                {
                    Log.EndOfStream(_logger, endpoint);
                    break;
                }

                var buffer = readResult.Buffer;

                // Parse 4-byte big-endian size prefix from the pipe buffer
                int size;
                if (buffer.FirstSpan.Length >= 4)
                {
                    // Fast path: first segment has at least 4 bytes (common case)
                    size = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(buffer.FirstSpan);
                }
                else
                {
                    // Slow path: size prefix spans two segments (rare)
                    Span<byte> sizeSpan = [0, 0, 0, 0];
                    buffer.Slice(0, 4).CopyTo(sizeSpan);
                    size = System.Buffers.Binary.BinaryPrimitives.ReadInt32BigEndian(sizeSpan);
                }

                if (size <= 0 || size > 100 * 1024 * 1024)
                {
                    _logger.LogWarning("Invalid Kafka request size {Size} from {Endpoint}", size, endpoint);
                    pipeReader.AdvanceTo(buffer.Start);
                    break;
                }

                var totalFrameSize = 4 + size;

                // Ensure the complete frame (size prefix + body) is buffered
                if (buffer.Length < totalFrameSize)
                {
                    pipeReader.AdvanceTo(buffer.Start, buffer.End);
                    readResult = await pipeReader.ReadAtLeastAsync(totalFrameSize, cancellationToken);
                    if (readResult.IsCompleted && readResult.Buffer.Length < totalFrameSize)
                    {
                        Log.EndOfStream(_logger, endpoint);
                        break;
                    }
                    buffer = readResult.Buffer;
                }

                // Copy request body into a pooled buffer for zero-copy parsing
                var requestBody = buffer.Slice(4, size);
                var rentedBuffer = ArrayPool<byte>.Shared.Rent(size);
                requestBody.CopyTo(rentedBuffer);

                // Parse using the Kafka protocol parser — span-based header, no MemoryStream/BinaryReader
                KafkaRequest request;
                try
                {
                    request = KafkaProtocolHandler.ParseRequest(rentedBuffer, size);
                }
                catch (UnsupportedApiVersionException ex)
                {
                    // Not a broken request, a client that did not ask which versions this broker takes: one line,
                    // and the connection closed as Kafka's broker closes it (#322).
                    _logger.LogWarning("{Refusal}, from {Endpoint}; closing the connection", ex.Message, endpoint);
                    ArrayPool<byte>.Shared.Return(rentedBuffer);
                    pipeReader.AdvanceTo(buffer.GetPosition(totalFrameSize));
                    break;
                }
                catch (Exception ex)
                {
                    // A request that cannot be read cannot be answered: there is no API to answer in, and often
                    // no correlation id. Kafka closes the connection for it. Reading on left the client waiting
                    // for an answer until its request timeout, and handed it the answer to its next request as
                    // the answer to this one (#281).
                    _logger.LogWarning(ex, "Failed to parse Kafka request ({Size} bytes) from {Endpoint}; closing the connection", size, endpoint);
                    ArrayPool<byte>.Shared.Return(rentedBuffer);
                    pipeReader.AdvanceTo(buffer.GetPosition(totalFrameSize));
                    break;
                }

                // Advance pipe past the consumed frame
                pipeReader.AdvanceTo(buffer.GetPosition(totalFrameSize));

                Log.RequestReceived(_logger, endpoint, request.ApiKey, size, request.CorrelationId);

                await writer.WriteAsync(new PendingKafkaRequest(request, size, rentedBuffer), cancellationToken);
            }
        }
        catch (EndOfStreamException) { Log.EndOfStream(_logger, endpoint); }
        catch (IOException ex) { Log.IoError(_logger, ex, endpoint); _metrics?.RecordError("io_error"); }
        catch (OperationCanceledException) { /* Shutdown */ }
        finally
        {
            writer.TryComplete();
            await pipeReader.CompleteAsync();
        }
    }

    /// <summary>
    /// Processor task: dequeues Kafka requests from channel and processes them in order.
    /// Sequential processing maintains partition ordering guarantees.
    /// </summary>
    private async Task ProcessKafkaRequestsAsync(
        System.IO.Pipelines.PipeWriter pipeWriter,
        ConnectionState connectionState,
        ChannelReader<PendingKafkaRequest> reader,
        EndPoint? endpoint,
        CancellationToken cancellationToken)
    {
        await foreach (var pending in reader.ReadAllAsync(cancellationToken))
        {
            try
            {
                // Timestamp instead of a Stopwatch object, and a cached name instead of
                // ApiKey.ToString() — both were paid per request, the Stopwatch even with
                // metrics disabled.
                var startTimestamp = _metrics is null ? 0L : System.Diagnostics.Stopwatch.GetTimestamp();
                var response = await ProcessRequestAsync(pending.Request, connectionState, cancellationToken);
                if (_metrics is not null)
                {
                    var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(startTimestamp);
                    _metrics.RecordRequest(ApiKeyName.Of(pending.Request.ApiKey), elapsed.TotalMilliseconds);
                }

                Log.SendingResponse(_logger, endpoint, response.CorrelationId);

                // Write response directly into PipeWriter — batches multiple responses
                // into a single socket write, reducing syscalls on the response path.
                try
                {
                    WriteResponseToPipeWriter(pipeWriter, response);
                }
                finally
                {
                    // A fetch response can serve its record sets out of borrowed storage memory
                    // (#78). Once the bytes are in the pipe's buffer the lease has done its job —
                    // released here, right after the write, so a fetch never holds a pooled buffer
                    // or a mapped view across the flush.
                    response.ReleaseBorrowedMemory();
                }

                await pipeWriter.FlushAsync(cancellationToken);
                Log.ResponseSent(_logger, endpoint);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (ex is UnansweredApiException or NotSignedInException)
            {
                _logger.LogWarning("{Refusal}, from {Endpoint}; closing the connection", ex.Message, endpoint);
                return;
            }
            catch (Exception ex)
            {
                // A request that failed in its handler, or whose answer could not be written, is answered with an
                // error response of its API, as Kafka answers it (#288). A Kafka client matches answers to requests
                // by their order, so where there is no such response nothing can be left out: the connection ends,
                // which is what every client retries on (#281).
                if (await TryAnswerFailureAsync(pipeWriter, pending, ex, endpoint, cancellationToken))
                    continue;
                return;
            }
            finally
            {
                // Return rented buffer to pool
                ArrayPool<byte>.Shared.Return(pending.RentedBuffer);
            }
        }
    }

    private async Task<bool> TryAnswerFailureAsync(
        System.IO.Pipelines.PipeWriter pipeWriter, PendingKafkaRequest pending, Exception failure, EndPoint? endpoint, CancellationToken cancellationToken)
    {
        ErrorResponse? response = null;
        try
        {
            // A client that is gone is no failed request.
            if (failure is not IOException { InnerException: System.Net.Sockets.SocketException })
                response = ErrorResponse.For(pending.Request, pending.RentedBuffer, pending.Size, failure);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "No error response could be built for {ApiKey} v{ApiVersion}", pending.Request.ApiKey, pending.Request.ApiVersion);
        }

        if (response is null && failure is RequestRefusedException { Code: var code })
        {
            // As Kafka does it for a produce that is not acknowledged: there is no answer to say it in.
            _logger.LogWarning("{ApiKey} request from {Endpoint} was refused: {ErrorCode}; closing the connection", pending.Request.ApiKey, endpoint, code);
            return false;
        }

        if (response is null)
        {
            _logger.LogError(failure, "Unhandled exception processing {ApiKey} (correlationId={CorrelationId}); closing the connection",
                pending.Request.ApiKey, pending.Request.CorrelationId);
            return false;
        }

        if (failure is RequestRefusedException refused)
        {
            _logger.LogInformation("{ApiKey} request from {Endpoint} was refused: {ErrorCode}", pending.Request.ApiKey, endpoint, refused.Code);
        }
        else
        {
            _logger.LogError(failure, "Unhandled exception processing {ApiKey} (correlationId={CorrelationId}); answered with an error",
                pending.Request.ApiKey, pending.Request.CorrelationId);
            _metrics?.RecordError("request_failed");
        }
        try
        {
            WriteResponseToPipeWriter(pipeWriter, response);
            await pipeWriter.FlushAsync(cancellationToken);
            return true;
        }
        catch (IOException ex)
        {
            Log.IoError(_logger, ex, endpoint);
            return false;
        }
    }

    /// <summary>
    /// Writes a Kafka response directly into a PipeWriter's buffer — zero intermediate
    /// allocation. The response body is serialized into a thread-local KafkaProtocolWriter,
    /// then the 4-byte size prefix + body are written into the PipeWriter's Span in one shot.
    /// </summary>
    private static void WriteResponseToPipeWriter(System.IO.Pipelines.PipeWriter pipeWriter, KafkaResponse response)
    {
        // Serialize response body into thread-local writer (no allocation)
        var bodyWriter = KafkaProtocolHandler.GetThreadLocalWriter();
        bodyWriter.Reset();
        response.WriteTo(bodyWriter);

        var bodySpan = bodyWriter.WrittenSpan;
        var totalLength = 4 + bodySpan.Length;

        // Write size prefix + body directly into PipeWriter's buffer (zero-copy)
        var destination = pipeWriter.GetSpan(totalLength);
        System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(destination, bodySpan.Length);
        bodySpan.CopyTo(destination.Slice(4));
        pipeWriter.Advance(totalLength);
    }

    private async Task<KafkaResponse> ProcessRequestAsync(KafkaRequest request, ConnectionState connectionState, CancellationToken cancellationToken)
    {
        // All coordinator APIs route through the dispatcher to their protocol-neutral ApiHandler
        // adapters, which own the Kafka<->neutral conversion (#59). Dispatch via the frozen
        // dictionary (O(1) lookup).
        var context = new RequestContext
        {
            ConnectionState = connectionState,
            ClientId = request.ClientId
        };

        return await _authorization.DispatchAsync(_dispatcher, request, context, cancellationToken);
    }
}
