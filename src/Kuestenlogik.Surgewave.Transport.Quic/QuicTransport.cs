using System.Buffers;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Quic;
using System.Net.Security;
using System.Runtime.Versioning;
using System.Security.Cryptography.X509Certificates;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Transport.Quic;

/// <summary>
/// Raw QUIC transport for the Surgewave native protocol. Same request/response and
/// pipelining semantics as <c>TcpTransport</c>, but rides on a single bidirectional
/// QUIC stream instead of a TCP socket.
/// </summary>
/// <remarks>
/// QUIC brings 0-RTT session resumption, per-stream flow control and packet-loss
/// resilience. On lossy networks this beats TCP because a dropped UDP packet does
/// not head-of-line-block the entire connection.
///
/// Requires msquic — Windows 11 / Server 2022+, or libmsquic on Linux.
/// </remarks>
[SupportedOSPlatform("windows")]
[SupportedOSPlatform("linux")]
[SupportedOSPlatform("macos")]
public sealed class QuicTransport : ISurgewaveTransport
{
    internal static readonly SslApplicationProtocol SurgewaveAlpn = new("surgewave/1");

    /// <summary>
    /// When set to <c>true</c>, the client skips server certificate validation.
    /// Only for dev and benchmark scenarios where the broker uses a self-signed
    /// certificate. Never enable in production — it disables all TLS integrity
    /// checks on the server identity.
    /// </summary>
    public static bool TrustAllCertificates { get; set; }

    private readonly TransportOptions _options;
    private QuicConnection? _connection;
    private QuicStream? _stream;
    private uint _requestIdCounter;
    private readonly byte[] _responseHeaderBuffer = new byte[SurgewaveResponseHeader.Size];
    private readonly byte[] _requestHeaderBuffer = new byte[SurgewaveNativeProtocol.HeaderSize];
    private readonly SemaphoreSlim _sendLock = new(1, 1);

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

    private readonly ConcurrentDictionary<SurgewaveOpCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task>> _pushHandlers = new();

    /// <inheritdoc/>
    public SurgewaveTransportType TransportType => SurgewaveTransportType.Quic;
    /// <summary>
    /// Whether this transport can still be used. A connection torn down after a half-written frame
    /// reports <see langword="false"/> even while the QUIC stream itself looks alive — the peer can
    /// no longer parse what arrives on it (#117).
    /// </summary>
    public bool IsConnected => Volatile.Read(ref _ended) is null && Volatile.Read(ref _connectionFaulted) == 0
        && _stream is not null && !_stream.ReadsClosed.IsCompleted;

    /// <inheritdoc/>
    public bool ServerSupportsCompression { get; private set; }

    /// <summary>Creates the transport with the given options. Nothing is connected yet.</summary>
    public QuicTransport(TransportOptions options)
    {
        _options = options;
        _watch = new ResponseWatch(options.ResponseTimeout);
    }

    /// <inheritdoc/>
    public void RegisterPushHandler(SurgewaveOpCode opCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task> handler)
    {
        ThrowIfNothingReadsPushes();
        _pushHandlers[opCode] = handler;
    }

    /// <inheritdoc/>
    public void UnregisterPushHandler(SurgewaveOpCode opCode)
        => _pushHandlers.TryRemove(opCode, out _);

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
        if (!QuicConnection.IsSupported)
        {
            throw new PlatformNotSupportedException(
                "QUIC is not supported on this platform. Install libmsquic on Linux or use Windows 11 / Windows Server 2022+.");
        }

        var clientAuth = new SslClientAuthenticationOptions
        {
            ApplicationProtocols = [SurgewaveAlpn],
            TargetHost = _options.Host,
            RemoteCertificateValidationCallback = _options.CertificateValidation ?? ValidateServerCertificate
        };

        if (_options.ClientCertificate is not null)
        {
            clientAuth.ClientCertificates = new X509CertificateCollection { _options.ClientCertificate };
        }

        var clientOptions = new QuicClientConnectionOptions
        {
            RemoteEndPoint = new DnsEndPoint(_options.Host, _options.Port),
            DefaultStreamErrorCode = 0x100,
            DefaultCloseErrorCode = 0x101,
            ClientAuthenticationOptions = clientAuth
        };

        // A broker that vanished is noticed (#289): the connection is kept alive while the broker answers, and
        // counts as lost once it has carried nothing for as long as the probes of a TCP connection would take.
        // Neither was set, so a connection whose peer was gone stood for as long as the client ran.
        if (_options.KeepAliveTime != Timeout.InfiniteTimeSpan)
        {
            clientOptions.KeepAliveInterval = _options.KeepAliveInterval;
            clientOptions.IdleTimeout = _options.KeepAliveTime + (_options.KeepAliveInterval * _options.KeepAliveRetryCount);
        }

        _connection = await QuicConnection.ConnectAsync(clientOptions, cancellationToken).ConfigureAwait(false);
        _stream = await _connection.OpenOutboundStreamAsync(QuicStreamType.Bidirectional, cancellationToken).ConfigureAwait(false);

        // Surgewave handshake: send magic + version, read header + capabilities.
        var handshakeBuffer = new byte[5];
        SurgewaveNativeProtocol.Magic.CopyTo(handshakeBuffer);
        handshakeBuffer[4] = SurgewaveNativeProtocol.Version;
        await _stream.WriteAsync(handshakeBuffer, cancellationToken).ConfigureAwait(false);
        await _stream.FlushAsync(cancellationToken).ConfigureAwait(false);

        await _stream.ReadExactlyAsync(_responseHeaderBuffer, cancellationToken).ConfigureAwait(false);
        var header = SurgewaveResponseHeader.ReadFrom(_responseHeaderBuffer);

        if (header.ErrorCode != SurgewaveErrorCode.None)
        {
            throw new InvalidOperationException($"Handshake failed: {header.ErrorCode}");
        }

        var payload = new byte[header.PayloadLength];
        await _stream.ReadExactlyAsync(payload, cancellationToken).ConfigureAwait(false);

        if (payload.Length >= 2)
        {
            ServerSupportsCompression = payload[1] != 0;
        }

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
                    // Cancelling here is free: nothing of this frame is on the wire yet, so only
                    // this caller is affected and the connection stays usable.
                    cancellationToken.ThrowIfCancellationRequested();

                    try
                    {
                        await NativeRequestFrameWriter.WriteWithDeadlineAsync(
                            _stream!, header, actualPayload, _requestHeaderBuffer, _options.WriteTimeout, cancellationToken);
                        await _stream!.FlushAsync(cancellationToken);
                    }
                    catch (Exception ex)
                    {
                        // The frame may be partially written, and there is no way to tell how far it
                        // got — the connection cannot be used again (#117).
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
                // Return before awaiting the response — see TcpTransport for the reasoning.
                if (compressionBuffer is not null)
                {
                    ArrayPool<byte>.Shared.Return(compressionBuffer);
                }
            }

            return await AwaitResponseAsync(requestId, pending, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            // Only the party that removes the entry owns the completion.
            _pendingRequests.TryRemove(requestId, out _);
            throw;
        }
    }

    /// <summary>
    /// Awaits the pooled response source, honouring cancellation. See
    /// <see cref="PendingResponse"/> for the ownership contract: whoever removes the entry from
    /// the pending map may complete it, and a cancelled request is never recycled (#80).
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
                ((QuicTransport, uint, PendingResponse, CancellationToken))state!;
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
                // Same split as the pipelined path: cancellation before the first byte is
                // harmless, a failure during the write leaves an unparseable stream behind (#117).
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    await NativeRequestFrameWriter.WriteWithDeadlineAsync(
                        _stream!, header, actualPayload, _requestHeaderBuffer, _options.WriteTimeout, cancellationToken);
                    await _stream!.FlushAsync(cancellationToken);
                }
                catch (Exception ex)
                {
                    FaultConnection(ex);
                    throw;
                }
            }
            finally
            {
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
            await _stream!.FlushAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            FaultConnection(ex);
        }
    }

    /// <summary>
    /// Reads one response payload off the wire into a lease (#80). An uncompressed frame is read
    /// into a pooled buffer that travels with the lease; a compressed frame is staged in a pool
    /// buffer and decompressed into an array the codec allocates anyway, so that lease owns nothing.
    /// On a failure mid-read the rent goes back before the exception leaves — nobody downstream
    /// will ever see this lease.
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
    /// Reads a server-push payload into memory the handler keeps. Push handlers are registered from
    /// outside the transport and their delegate contract says nothing about when the bytes stop
    /// being valid, so this path keeps allocating rather than lending a pooled buffer to code that
    /// may hold on to it (#80).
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

                // The lease holds a pooled buffer, so it needs an owner on every branch: one rule for both
                // transports.
                ResponseDelivery.DeliverOrRelease(_pendingRequests, responseHeader.RequestId, lease);
            }

            // Cancelled between two answers: the same end as a cancelled read, and not a silent one.
            throw new OperationCanceledException(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Fail everything still in flight: no one will read those responses now (#80).
            EndConnection(new ObjectDisposedException(nameof(QuicTransport), "The transport was disposed while requests were in flight."));
        }
        catch (Exception ex)
        {
            // The broker closed the stream or the connection, or what arrived could not be read: nothing reads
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
    /// <para>A frame is a header plus exactly <c>PayloadLength</c> bytes. A write that stops in the
    /// middle leaves the peer waiting for bytes that never arrive, with no delimiter it could
    /// resynchronise on — everything sent afterwards is read as the tail of the abandoned payload.
    /// Failing only the caller that cancelled would leave a connection that looks healthy and
    /// silently swallows every later response.</para>
    ///
    /// <para>Waiters are failed with an <see cref="IOException"/> because that is what the client's
    /// consumer recognises as a connection error and reconnects on.</para>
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

        // Aborted first: a stream that is only disposed waits for a broker that does not answer.
        try { _stream?.Abort(QuicAbortDirection.Both, 0x101); }
        catch (ObjectDisposedException) { /* disposal already under way */ }

        _stream?.Dispose();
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
                try { await _readerTask; }
                catch (OperationCanceledException) { }
            }
            if (_watchTask != null)
            {
                await _watchTask;
            }
            _readerCts.Dispose();
        }

        if (_stream is not null)
        {
            await _stream.DisposeAsync();
        }

        if (_connection is not null)
        {
            try { await _connection.CloseAsync(0); } catch { /* best-effort */ }
            await _connection.DisposeAsync();
        }

        _sendLock.Dispose();
    }

    private bool ValidateServerCertificate(
        object sender,
        X509Certificate? certificate,
        X509Chain? chain,
        SslPolicyErrors sslPolicyErrors)
    {
        // Per-instance override takes precedence over global static.
        if (_options.TrustAllCertificates == true)
            return true;
        if (_options.TrustAllCertificates == false)
            return sslPolicyErrors == SslPolicyErrors.None;

        // Fallback to global static flag.
        if (TrustAllCertificates)
            return true;

        return sslPolicyErrors == SslPolicyErrors.None;
    }
}
