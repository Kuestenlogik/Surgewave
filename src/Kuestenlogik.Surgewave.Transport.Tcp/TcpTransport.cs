using System.Buffers;
using System.Collections.Concurrent;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Transport.Tcp;

/// <summary>
/// TCP/IP transport implementation for Surgewave native protocol.
/// Supports pipelined and synchronous request modes.
/// </summary>
public sealed class TcpTransport : ISurgewaveTransport
{
    private readonly TransportOptions _options;
    private TcpClient? _client;
    private NetworkStream? _stream;
    private uint _requestIdCounter;
    private readonly byte[] _responseHeaderBuffer = new byte[SurgewaveResponseHeader.Size];
    private readonly byte[] _requestHeaderBuffer = new byte[SurgewaveNativeProtocol.HeaderSize];
    private readonly SemaphoreSlim _sendLock = new(1, 1);

    // Pipelining support
    private readonly ConcurrentDictionary<uint, PendingResponse> _pendingRequests = new();
    private readonly ConcurrentBag<PendingResponse> _pendingRequestPool = new();
    private int _pendingRequestPoolSize;
    private const int MaxPendingRequestPoolSize = 100;
    private Task? _readerTask;
    private Task? _watchTask;
    private CancellationTokenSource? _readerCts;

    // Says when the broker is there and does not answer (#301). With one request at a time the pings sent meanwhile
    // are remembered: their answers come before or after the one that is waited for.
    private readonly ResponseWatch _watch;
    private readonly ConcurrentDictionary<uint, byte> _pings = new();

    // 0 = usable, 1 = torn down with more to come on the wire that nobody could make sense of (#117).
    private int _connectionFaulted;

    // Why the connection ended; null while it stands. Set once, and before the requests waiting on the connection
    // are failed with it: a request that registers itself afterwards finds it and fails the same way (#281).
    private Exception? _ended;
    private readonly TaskCompletionSource<Exception> _connectionEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <inheritdoc />
    public Task<Exception> ConnectionEnded => _connectionEnded.Task;

    // Server-push handler support (streaming subscriptions)
    private readonly ConcurrentDictionary<SurgewaveOpCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task>> _pushHandlers = new();

    /// <inheritdoc/>
    public SurgewaveTransportType TransportType => SurgewaveTransportType.Tcp;

    /// <summary>
    /// Whether this transport can still be used. A connection that was torn down after a
    /// half-written frame reports <see langword="false"/> even though the socket may still look
    /// open to the OS — the peer stopped making sense of the stream, so it is not usable (#117).
    /// </summary>
    public bool IsConnected => Volatile.Read(ref _ended) is null && Volatile.Read(ref _connectionFaulted) == 0 && _client?.Connected == true;

    /// <inheritdoc/>
    public bool ServerSupportsCompression { get; private set; }

    /// <summary>Creates the transport with the given options. Nothing is connected yet.</summary>
    public TcpTransport(TransportOptions options)
    {
        _options = options;
        _watch = new ResponseWatch(options.ResponseTimeout);
    }

    /// <summary>
    /// Register a handler for unsolicited server-push messages identified by op-code.
    /// Push messages arrive with RequestId == 0 and are dispatched here instead of
    /// completing a pending request.
    /// </summary>
    public void RegisterPushHandler(SurgewaveOpCode opCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task> handler)
    {
        ThrowIfNothingReadsPushes();
        _pushHandlers[opCode] = handler;
    }

    /// <summary>
    /// Remove a previously registered push handler.
    /// </summary>
    public void UnregisterPushHandler(SurgewaveOpCode opCode)
    {
        _pushHandlers.TryRemove(opCode, out _);
    }

    // With one request at a time the connection is read only while a request waits for its answer.
    private void ThrowIfNothingReadsPushes()
    {
        if (!_options.EnablePipelining)
            throw new NotSupportedException("What the broker pushes is read only on a pipelined connection: enable pipelining to subscribe.");
    }

    /// <summary>
    /// Next correlation id, never zero. Zero is the wire's marker for an unsolicited server push
    /// (see <see cref="RegisterPushHandler"/>), so a request must not carry it: the reader loop
    /// routes on that value and would hand the response to a push handler instead of to the waiter,
    /// which then never completes. The counter is 32-bit, so a long-lived connection does reach the
    /// wrap — skipping the reserved value costs one branch per request.
    /// </summary>
    private uint NextRequestId()
    {
        uint id;
        do
        {
            id = Interlocked.Increment(ref _requestIdCounter);
        }
        while (id == 0);

        return id;
    }

    private PendingResponse RentPendingRequest()
    {
        if (_pendingRequestPool.TryTake(out var request))
        {
            Interlocked.Decrement(ref _pendingRequestPoolSize);
            request.Reset();
            return request;
        }
        return new PendingResponse();
    }

    private void ReturnPendingRequest(PendingResponse request)
    {
        if (Interlocked.Increment(ref _pendingRequestPoolSize) <= MaxPendingRequestPoolSize)
        {
            _pendingRequestPool.Add(request);
        }
        else
        {
            Interlocked.Decrement(ref _pendingRequestPoolSize);
        }
    }

    /// <inheritdoc/>
    public async ValueTask ConnectAsync(CancellationToken cancellationToken = default)
    {
        _client = new TcpClient
        {
            NoDelay = true,
            SendBufferSize = _options.SendBufferSize,
            ReceiveBufferSize = _options.ReceiveBufferSize
        };

        await _client.ConnectAsync(_options.Host, _options.Port, cancellationToken);
        TcpKeepAlive.Apply(_client.Client, _options);
        _stream = _client.GetStream();

        // Send magic bytes + version for handshake
        var handshakeBuffer = new byte[5];
        SurgewaveNativeProtocol.Magic.CopyTo(handshakeBuffer);
        handshakeBuffer[4] = SurgewaveNativeProtocol.Version;
        await _stream.WriteAsync(handshakeBuffer, cancellationToken);

        // Read handshake response
        await _stream.ReadExactlyAsync(_responseHeaderBuffer, cancellationToken);
        var header = SurgewaveResponseHeader.ReadFrom(_responseHeaderBuffer);

        if (header.ErrorCode != SurgewaveErrorCode.None)
        {
            throw new InvalidOperationException($"Handshake failed: {header.ErrorCode}");
        }

        // Read handshake payload (version + capabilities)
        var payload = new byte[header.PayloadLength];
        await _stream.ReadExactlyAsync(payload, cancellationToken);

        // Parse capabilities: [version:1][compression:1][streaming:1][reserved:2]
        if (payload.Length >= 2)
        {
            ServerSupportsCompression = payload[1] != 0;
        }

        // Start background reader task for pipelined mode
        if (_options.EnablePipelining)
        {
            _readerCts = new CancellationTokenSource();
            _readerTask = Task.Run(() => ReaderLoopAsync(_readerCts.Token));
            _watchTask = _watch.WatchAsync(
                () => !_pendingRequests.IsEmpty || !_pushHandlers.IsEmpty,
                () => { _ = PingAsync(_readerCts.Token); return Task.CompletedTask; },
                () => TearDown(_watch.Describe(_options.Host, _options.Port)),
                _readerCts.Token);
        }
    }

    /// <summary>
    /// Sends a request and materializes the response into memory the caller keeps (#80). The
    /// payload is copied out of the transport's pooled read so the buffer can go back immediately —
    /// this signature cannot express a loan. Callers on a hot path should use
    /// <see cref="SendRequestLeasedAsync"/>, which skips the copy.
    /// </summary>
    public async ValueTask<(SurgewaveResponseHeader Header, ReadOnlyMemory<byte> Payload)> SendRequestAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        bool compress = true,
        CancellationToken cancellationToken = default)
    {
        using var lease = await SendRequestLeasedAsync(opCode, payload, compress, cancellationToken).ConfigureAwait(false);
        return (lease.Header, lease.Payload.ToArray());
    }

    /// <inheritdoc />
    public async ValueTask<SurgewaveResponseLease> SendRequestLeasedAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        bool compress = true,
        CancellationToken cancellationToken = default)
    {
        if (_options.EnablePipelining)
        {
            return await SendRequestPipelinedAsync(opCode, payload, compress, cancellationToken);
        }
        return await SendRequestSynchronousAsync(opCode, payload, compress, cancellationToken);
    }

    private async ValueTask<SurgewaveResponseLease> SendRequestPipelinedAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        bool compress,
        CancellationToken cancellationToken)
    {
        var requestId = NextRequestId();
        var pending = RentPendingRequest();

        _pendingRequests[requestId] = pending;

        try
        {
            // Registered first, looked at second: the connection's end is recorded before the registered requests
            // are failed, so a request is either seen by that or sees this. A request made after the reader had
            // gone was written into a socket the broker had closed and waited for an answer nobody would read (#281).
            if (Volatile.Read(ref _ended) is { } ended)
            {
                throw ConnectionLoss.Again(ended);
            }

            var flags = SurgewaveProtocolFlags.None;
            ReadOnlyMemory<byte> actualPayload = payload;
            byte[]? compressionBuffer = null;

            if (compress && _options.EnableCompression && ServerSupportsCompression &&
                payload.Length >= NativeCompressionCodec.MinCompressionSize &&
                NativeCompressionCodec.TryCompressWithHeader(payload.Span, out compressionBuffer, out var frameLength))
            {
                actualPayload = compressionBuffer.AsMemory(0, frameLength);
                flags |= SurgewaveProtocolFlags.Compressed;
            }

            try
            {
                await _sendLock.WaitAsync(cancellationToken);
                try
                {
                    var header = new SurgewaveRequestHeader
                    {
                        Flags = flags,
                        RequestId = requestId,
                        OpCode = opCode,
                        PayloadLength = actualPayload.Length
                    };

                    // Cancelling here is free: nothing of this frame is on the wire yet, so the
                    // connection stays intact and only this caller is affected. That is the common
                    // case — a request cancelled while it waited for the send lock.
                    cancellationToken.ThrowIfCancellationRequested();

                    try
                    {
                        await NativeRequestFrameWriter.WriteWithDeadlineAsync(
                            _stream!, header, actualPayload, _requestHeaderBuffer, _options.WriteTimeout, cancellationToken);
                    }
                    catch (Exception ex)
                    {
                        // From here on the frame may be partially written, and there is no way to
                        // tell how far it got. The connection cannot be used again (#117).
                        FaultConnection(ex);
                        throw;
                    }
                }
                finally
                {
                    _sendLock.Release();
                }
            }
            finally
            {
                // Return before awaiting the response: otherwise every in-flight request would
                // hold a pool array for a full round-trip. actualPayload is dead from here on.
                if (compressionBuffer is not null)
                {
                    ArrayPool<byte>.Shared.Return(compressionBuffer);
                }
            }

            return await AwaitResponseAsync(requestId, pending, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            // Only the party that removes the entry owns the completion; if the reader
            // already took it, it will complete the (now unobserved) response itself.
            _pendingRequests.TryRemove(requestId, out _);
            throw;
        }
    }

    /// <summary>
    /// Awaits the pooled response source, honouring cancellation. The pending-request map is the
    /// arbiter: whoever removes the entry may complete it. A cancelled request is never recycled —
    /// the reader may still hold a reference, and reusing it would deliver a response to an
    /// unrelated caller (#80).
    /// </summary>
    private async ValueTask<SurgewaveResponseLease> AwaitResponseAsync(
        uint requestId, PendingResponse pending, CancellationToken cancellationToken)
    {
        if (!cancellationToken.CanBeCanceled)
        {
            var result = await pending.ValueTask.ConfigureAwait(false);
            ReturnPendingRequest(pending);
            return result;
        }

        await using var registration = cancellationToken.Register(static state =>
        {
            var (transport, id, source, token) =
                ((TcpTransport, uint, PendingResponse, CancellationToken))state!;
            if (transport._pendingRequests.TryRemove(id, out _))
                source.TrySetCanceled(token);
        }, (this, requestId, pending, cancellationToken)).ConfigureAwait(false);

        var response = await pending.ValueTask.ConfigureAwait(false);
        ReturnPendingRequest(pending);
        return response;
    }

    private async ValueTask<SurgewaveResponseLease> SendRequestSynchronousAsync(
        SurgewaveOpCode opCode,
        ReadOnlyMemory<byte> payload,
        bool compress,
        CancellationToken cancellationToken)
    {
        await _sendLock.WaitAsync(cancellationToken);
        try
        {
            if (Volatile.Read(ref _ended) is { } ended)
            {
                throw ConnectionLoss.Again(ended);
            }

            var requestId = NextRequestId();

            var flags = SurgewaveProtocolFlags.None;
            ReadOnlyMemory<byte> actualPayload = payload;
            byte[]? compressionBuffer = null;

            if (compress && _options.EnableCompression && ServerSupportsCompression &&
                payload.Length >= NativeCompressionCodec.MinCompressionSize &&
                NativeCompressionCodec.TryCompressWithHeader(payload.Span, out compressionBuffer, out var frameLength))
            {
                actualPayload = compressionBuffer.AsMemory(0, frameLength);
                flags |= SurgewaveProtocolFlags.Compressed;
            }

            try
            {
                var header = new SurgewaveRequestHeader
                {
                    Flags = flags,
                    RequestId = requestId,
                    OpCode = opCode,
                    PayloadLength = actualPayload.Length
                };

                // Same split as the pipelined path: cancellation before the first byte is harmless,
                // a failure during the write leaves an unparseable stream behind (#117).
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    await NativeRequestFrameWriter.WriteWithDeadlineAsync(
                        _stream!, header, actualPayload, _requestHeaderBuffer, _options.WriteTimeout, cancellationToken);
                }
                catch (Exception ex)
                {
                    FaultConnection(ex);
                    throw;
                }
            }
            finally
            {
                // The request is on the wire; the rent is not needed for the response read.
                if (compressionBuffer is not null)
                {
                    ArrayPool<byte>.Shared.Return(compressionBuffer);
                }
            }

            var answer = ReadAnswerAsync(requestId, cancellationToken).AsTask();
            try
            {
                if (await _watch.WaitForAsync(answer, PingBetweenAsync).ConfigureAwait(false))
                    return await answer.ConfigureAwait(false);

                // Read no further once the connection is torn down; what it ends with is nobody's.
                _ = answer.ContinueWith(
                    static late => { if (late.IsCompletedSuccessfully) late.Result.Dispose(); else _ = late.Exception; },
                    CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                throw TearDown(_watch.Describe(_options.Host, _options.Port));
            }
            catch (IOException) when (Volatile.Read(ref _ended) is { } lost)
            {
                throw ConnectionLoss.Again(lost);
            }
            catch (IOException ex)
            {
                // The answer did not come because the connection went: said in those words, and remembered for
                // the requests after this one (#281).
                throw EndConnection(ConnectionLoss.Describe(ex, _options.Host, _options.Port));
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                AbandonConnection();
                throw;
            }
        }
        finally
        {
            _sendLock.Release();
        }
    }

    /// <summary>
    /// Reads the answer to <paramref name="requestId"/>, with one request at a time. Answers to pings sent while an
    /// earlier request waited are passed over. Any other answer means that the two ends are out of step, which no
    /// later request would get over: the connection ends with it (#301).
    /// </summary>
    private async ValueTask<SurgewaveResponseLease> ReadAnswerAsync(uint requestId, CancellationToken cancellationToken)
    {
        while (true)
        {
            await _watch.ReadExactlyAsync(_stream!, _responseHeaderBuffer, cancellationToken).ConfigureAwait(false);
            var header = SurgewaveResponseHeader.ReadFrom(_responseHeaderBuffer);
            if (header.RequestId != requestId && !_pings.TryRemove(header.RequestId, out _))
            {
                throw TearDown(new IOException(
                    $"The connection to the broker at {_options.Host}:{_options.Port} was closed: it answered request " +
                    $"{header.RequestId} where the answer to request {requestId} was awaited."));
            }

            var lease = await ReadPayloadAsync(_stream!, header, cancellationToken).ConfigureAwait(false);
            if (header.RequestId == requestId)
                return lease;

            lease.Dispose();
        }
    }

    // Asks the broker for a sign of life; what comes back counts, and nothing here waits for it.
    private async Task PingAsync(CancellationToken cancellationToken)
    {
        try
        {
            (await SendRequestLeasedAsync(SurgewaveOpCode.Ping, ReadOnlyMemory<byte>.Empty, compress: false, cancellationToken)
                .ConfigureAwait(false)).Dispose();
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or ObjectDisposedException or TimeoutException)
        {
            // The connection ended, which its requests are told.
        }
    }

    // The same with one request at a time, whose turn to write it still is.
    private async Task PingBetweenAsync()
    {
        var ping = new SurgewaveRequestHeader { RequestId = NextRequestId(), OpCode = SurgewaveOpCode.Ping };
        _pings[ping.RequestId] = 0;
        try
        {
            await NativeRequestFrameWriter.WriteWithDeadlineAsync(
                _stream!, ping, ReadOnlyMemory<byte>.Empty, _requestHeaderBuffer, _options.WriteTimeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            FaultConnection(ex);
        }
    }

    /// <summary>
    /// Reads one response payload off the wire into a lease (#80).
    /// <para>
    /// An uncompressed frame is read into a pooled buffer that travels with the lease, so a fetch
    /// no longer allocates an array the size of the fetched data. A compressed frame is staged in a
    /// pool buffer and decompressed into an array the codec allocates anyway — that lease owns
    /// nothing and disposing it is free.
    /// </para>
    /// <para>
    /// Ownership starts here: on any failure mid-read the rent goes back before the exception
    /// leaves, because nobody downstream will ever see this lease.
    /// </para>
    /// </summary>
    private async ValueTask<SurgewaveResponseLease> ReadPayloadAsync(
        Stream stream, SurgewaveResponseHeader header, CancellationToken cancellationToken)
    {
        var length = header.PayloadLength;
        if (length <= 0)
        {
            return new SurgewaveResponseLease(header, ReadOnlyMemory<byte>.Empty);
        }

        if ((header.Flags & SurgewaveProtocolFlags.Compressed) != 0)
        {
            var staging = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                await _watch.ReadExactlyAsync(stream, staging.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
                return new SurgewaveResponseLease(header, NativeCompressionCodec.DecompressWithHeader(staging.AsSpan(0, length)));
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(staging);
            }
        }

        var buffer = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            await _watch.ReadExactlyAsync(stream, buffer.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            ArrayPool<byte>.Shared.Return(buffer);
            throw;
        }

        return new SurgewaveResponseLease(header, buffer, length);
    }

    /// <summary>
    /// Reads a server-push payload into memory the handler keeps.
    ///
    /// <para>Push handlers are registered from outside the transport and the delegate contract
    /// hands them a plain <see cref="ReadOnlyMemory{T}"/> — nothing tells a handler when the bytes
    /// would stop being valid, so this path deliberately keeps allocating rather than lending a
    /// pooled buffer to code that may hold on to it (#80).</para>
    /// </summary>
    private async ValueTask<ReadOnlyMemory<byte>> ReadPushPayloadAsync(
        Stream stream, SurgewaveResponseHeader header, CancellationToken cancellationToken)
    {
        var length = header.PayloadLength;
        if (length <= 0)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        if ((header.Flags & SurgewaveProtocolFlags.Compressed) != 0)
        {
            var staging = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                await _watch.ReadExactlyAsync(stream, staging.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
                return NativeCompressionCodec.DecompressWithHeader(staging.AsSpan(0, length));
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(staging);
            }
        }

        var payload = new byte[length];
        await _watch.ReadExactlyAsync(stream, payload, cancellationToken).ConfigureAwait(false);
        return payload;
    }

    private async Task ReaderLoopAsync(CancellationToken cancellationToken)
    {
        var headerBuffer = new byte[SurgewaveResponseHeader.Size];

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await _watch.ReadExactlyAsync(_stream!, headerBuffer, cancellationToken).ConfigureAwait(false);
                var responseHeader = SurgewaveResponseHeader.ReadFrom(headerBuffer);

                // Push frames (RequestId 0) go to handlers that own their bytes, so they are read
                // on the allocating path; everything else is a response and can be lent out.
                if (responseHeader.RequestId == 0)
                {
                    var pushPayload = await ReadPushPayloadAsync(_stream!, responseHeader, cancellationToken).ConfigureAwait(false);
                    PushDelivery.Deliver(_pushHandlers, responseHeader, pushPayload);
                    continue;
                }

                var lease = await ReadPayloadAsync(_stream!, responseHeader, cancellationToken).ConfigureAwait(false);

                // The lease holds a pooled buffer, so it needs an owner on every branch. The rule
                // is shared with the QUIC transport so a fix cannot land on only one of them (#117).
                ResponseDelivery.DeliverOrRelease(_pendingRequests, responseHeader.RequestId, lease);
            }

            // Cancelled between two answers: the same end as a cancelled read, and not a silent one.
            throw new OperationCanceledException(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Normal shutdown — but everything still in flight has to be failed, otherwise
            // those awaiters would hang forever: nothing will ever read their response
            // once this loop is gone (#80).
            EndConnection(new ObjectDisposedException(nameof(TcpTransport), "The transport was disposed while requests were in flight."));
        }
        catch (Exception ex)
        {
            // The broker closed the connection, it was reset, or what arrived could not be read: nothing reads
            // an answer from here on, so every request that waits for one fails, and says why (#281).
            EndConnection(ConnectionLoss.Describe(ex, _options.Host, _options.Port));
        }
    }

    /// <summary>
    /// Records why the connection ended and fails every request waiting on it with that (#281). The first reason
    /// stays; whatever is found waiting later is failed with it too.
    /// </summary>
    /// <returns>The reason the connection ended with, which is <paramref name="reason"/> unless it had ended before.</returns>
    private Exception EndConnection(Exception reason)
    {
        var ended = Interlocked.CompareExchange(ref _ended, reason, null) ?? reason;
        _connectionEnded.TrySetResult(ended);
        FailAllPending(ended);
        return ended;
    }

    /// <summary>
    /// Tears the connection down after a request frame could not be written completely (#117).
    ///
    /// <para><b>Why a failed write is fatal.</b> A frame is a header plus exactly
    /// <c>PayloadLength</c> bytes. If the write stops in the middle — a cancellation while the
    /// socket buffer is full, or an I/O error — the peer has consumed the header and is waiting for
    /// bytes that will never come. It cannot resynchronise: there is no frame delimiter to scan
    /// for. Everything written afterwards is read as the tail of the abandoned payload, so every
    /// later response is lost and its caller waits forever. Reporting the failure only to the
    /// caller that cancelled would leave the connection looking healthy while it is unusable.</para>
    ///
    /// <para>The exception handed to the waiters is an <see cref="IOException"/> on purpose: that is
    /// what the client's consumer treats as a connection error, so its reconnect path takes over
    /// instead of surfacing an unfamiliar failure.</para>
    /// </summary>
    private void FaultConnection(Exception cause)
        => TearDown(new IOException(
            "The connection was torn down: a request frame could not be written completely, so the stream is no longer in a state the peer can parse.",
            cause));

    /// <summary>Ends the connection with <paramref name="reason"/> and closes it from this side. Once.</summary>
    /// <returns>The reason the connection ended with.</returns>
    private Exception TearDown(Exception reason)
    {
        if (Interlocked.Exchange(ref _connectionFaulted, 1) != 0)
            return Volatile.Read(ref _ended) ?? reason;

        var ended = EndConnection(reason);

        // Stop the reader before the stream goes away; it fails its own pendings if it loses the race.
        try { _readerCts?.Cancel(); }
        catch (ObjectDisposedException) { /* disposal already under way */ }

        _stream?.Dispose();
        _client?.Dispose();
        return ended;
    }

    /// <summary>
    /// Ends the connection after a request was cancelled while its answer was awaited, one request at a time (#289).
    /// </summary>
    /// <remarks>
    /// The request is with the broker, and its answer comes, in whole or in the part the cancelled read had not yet
    /// taken. With one request at a time nothing reads it but the next request, which took it for its own answer
    /// and failed with "Request ID mismatch", or read the rest of a frame as a header. Nothing tells how far the
    /// read got, so the stream cannot be put back in step; the next request fails with what is said here and the
    /// caller connects again. A pipelined connection has a reader of its own and is not affected.
    /// </remarks>
    private void AbandonConnection()
        => TearDown(new IOException(
            $"The connection to {_options.Host}:{_options.Port} was closed: a request was cancelled while its answer was awaited, " +
            "and with one request at a time the next request would have read that answer as its own."));

    private void FailAllPending(Exception exception)
    {
        foreach (var kvp in _pendingRequests)
        {
            if (_pendingRequests.TryRemove(kvp.Key, out var pending))
            {
                pending.TrySetException(exception);
            }
        }
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_readerCts != null)
        {
            await _readerCts.CancelAsync();
            if (_readerTask != null)
            {
                try
                {
                    await _readerTask;
                }
                catch (OperationCanceledException)
                {
                    // Expected
                }
            }
            if (_watchTask != null)
            {
                await _watchTask;
            }
            _readerCts.Dispose();
        }

        _stream?.Dispose();
        _client?.Dispose();
        _sendLock.Dispose();
    }
}
