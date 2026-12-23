using System.Buffers.Binary;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Kuestenlogik.Surgewave.Core.Security;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;

/// <summary>
/// One connection of a cluster link to one broker of the remote cluster, encrypted and signed in as the link says. It
/// answers one request at a time, and is of no use once one has failed: <see cref="IsUsable"/>.
/// </summary>
internal sealed class RemoteConnection : IAsyncDisposable
{
    // The answer to a request that waits for nothing; a fetch says how long it waits on top.
    private static readonly TimeSpan AnswerTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(10);

    // An answer a broker of a real cluster would not send; the length comes off the wire and is allocated.
    private const int LargestAnswer = 1024 * 1024 * 1024;

    private readonly IPeerConnection _connection;
    private readonly IPeerStreamLease _lease;
    private readonly string _clientId;
    private readonly SemaphoreSlim _oneAtATime = new(1, 1);
    private Stream _stream;
    private int _correlationId;
    private volatile bool _failed;
    private int _disposed;

    private RemoteConnection(IPeerConnection connection, IPeerStreamLease lease, string clientId)
    {
        _connection = connection;
        _lease = lease;
        _clientId = clientId;
        _stream = lease.Stream;
    }

    public bool IsUsable => !_failed && _disposed == 0 && _connection.IsConnected;

    public static async Task<RemoteConnection> OpenAsync(
        IPeerTransport transport, RemoteEndpoint endpoint, ClusterLinkConfig config, CancellationToken cancellationToken)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        bounded.CancelAfter(ConnectTimeout);
        try
        {
            var peer = await transport.ConnectAsync(endpoint.Host, endpoint.Port, bounded.Token).ConfigureAwait(false);
            IPeerStreamLease lease;
            try
            {
                lease = await peer.AcquireStreamAsync(bounded.Token).ConfigureAwait(false);
            }
            catch
            {
                await peer.DisposeAsync().ConfigureAwait(false);
                throw;
            }

#pragma warning disable CA2000 // The caller's to dispose of, once it is signed in; disposed of below where it is not.
            var connection = new RemoteConnection(peer, lease, $"surgewave-link-{config.LinkId}");
#pragma warning restore CA2000
            try
            {
                if (config.UsesTls)
                    await connection.EncryptAsync(endpoint.Host, config, bounded.Token).ConfigureAwait(false);
                if (config.UsesSasl)
                    await connection.SignInAsync(config, bounded.Token).ConfigureAwait(false);
                return connection;
            }
            catch
            {
                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"{endpoint} did not take the connection within {ConnectTimeout.TotalSeconds:0} s");
        }
    }

    /// <summary>Sends a request and reads the body of its answer.</summary>
    public async Task<ReadOnlyMemory<byte>> AskAsync(
        short apiKey, short version, Action<KafkaRequestWriter> write, TimeSpan waits, CancellationToken cancellationToken)
    {
        await _oneAtATime.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            bounded.CancelAfter(AnswerTimeout + waits);
            // Whatever stops the exchange leaves an answer on the wire that belongs to no later request.
            var exchanged = false;
            try
            {
                var correlationId = ++_correlationId;
                var request = new KafkaRequestWriter();
                request.Int16(apiKey);
                request.Int16(version);
                request.Int32(correlationId);
                request.String(_clientId);
                write(request);

                var length = new byte[4];
                BinaryPrimitives.WriteInt32BigEndian(length, request.Written.Length);
                await _stream.WriteAsync(length, bounded.Token).ConfigureAwait(false);
                await _stream.WriteAsync(request.Written, bounded.Token).ConfigureAwait(false);
                await _stream.FlushAsync(bounded.Token).ConfigureAwait(false);

                await _stream.ReadExactlyAsync(length, bounded.Token).ConfigureAwait(false);
                var size = BinaryPrimitives.ReadInt32BigEndian(length);
                if (size is < 4 or > LargestAnswer)
                    throw new InvalidDataException($"The remote cluster announced an answer of {size} bytes");
                var answer = new byte[size];
                await _stream.ReadExactlyAsync(answer, bounded.Token).ConfigureAwait(false);
                if (BinaryPrimitives.ReadInt32BigEndian(answer) != correlationId)
                    throw new InvalidDataException("The remote cluster answered another request than the one it was sent");
                exchanged = true;
                return answer.AsMemory(4);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException("The remote cluster did not answer in time");
            }
            finally
            {
                _failed |= !exchanged;
            }
        }
        finally
        {
            _oneAtATime.Release();
        }
    }

    private async Task EncryptAsync(string host, ClusterLinkConfig config, CancellationToken cancellationToken)
    {
        var options = new SslClientAuthenticationOptions { TargetHost = host };
        if (config.SslCaLocation is { Length: > 0 } authorities)
        {
            var policy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust, RevocationMode = X509RevocationMode.NoCheck };
            policy.CustomTrustStore.ImportFromPemFile(authorities);
            options.CertificateChainPolicy = policy;
        }
        if (config.SslCertificateLocation is { Length: > 0 } own)
            options.ClientCertificates = [OwnCertificate(own, config.SslKeyLocation, config.SslKeyPassword)];

        var encrypted = new SslStream(_stream, leaveInnerStreamOpen: false);
        _stream = encrypted;
        await encrypted.AuthenticateAsClientAsync(options, cancellationToken).ConfigureAwait(false);
    }

    private static X509Certificate2 OwnCertificate(string certificate, string? key, string? password)
    {
        using var pem = string.IsNullOrEmpty(password)
            ? X509Certificate2.CreateFromPemFile(certificate, key)
            : X509Certificate2.CreateFromEncryptedPemFile(certificate, password, key);
        // Windows does not take a key that is only in memory for a handshake.
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }

    private async Task SignInAsync(ClusterLinkConfig config, CancellationToken cancellationToken)
    {
        var mechanism = config.SaslMechanism.ToUpperInvariant();
        var offered = await AskAsync(RemoteApi.SaslHandshake, 1, w => w.String(mechanism), TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
        if (new KafkaResponseReader(offered).Int16() != 0)
            throw new AuthenticationException($"The remote cluster does not offer {mechanism}");

        var username = config.SaslUsername ?? "";
        var password = config.SaslPassword ?? "";
        if (mechanism == ClusterLinkConfig.PlainMechanism)
        {
            await AuthenticateAsync(Encoding.UTF8.GetBytes($"\0{username}\0{password}"), cancellationToken).ConfigureAwait(false);
            return;
        }

        var scram = new ScramClient(mechanism, username, password);
        var challenge = await AuthenticateAsync(scram.First(), cancellationToken).ConfigureAwait(false);
        var outcome = await AuthenticateAsync(scram.Final(challenge.Span), cancellationToken).ConfigureAwait(false);
        scram.Verify(outcome.Span);
    }

    private async Task<ReadOnlyMemory<byte>> AuthenticateAsync(byte[] message, CancellationToken cancellationToken)
    {
        var answer = await AskAsync(RemoteApi.SaslAuthenticate, 0, w => w.Bytes(message), TimeSpan.Zero, cancellationToken).ConfigureAwait(false);
        var reader = new KafkaResponseReader(answer);
        var error = reader.Int16();
        var reason = reader.String();
        return error == 0 ? reader.Bytes() : throw new AuthenticationException($"The remote cluster refused the sign-in: {reason ?? $"error {error}"}");
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        // The stream over the connection first, whose end may not reach a broker that has gone.
        if (_stream is SslStream encrypted)
        {
            try { await encrypted.DisposeAsync().ConfigureAwait(false); }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException) { }
        }
        await _lease.DisposeAsync().ConfigureAwait(false);
        await _connection.DisposeAsync().ConfigureAwait(false);

        // A request under way has failed on the closed stream by now, or does at once.
        await _oneAtATime.WaitAsync().ConfigureAwait(false);
        _oneAtATime.Dispose();
    }
}
