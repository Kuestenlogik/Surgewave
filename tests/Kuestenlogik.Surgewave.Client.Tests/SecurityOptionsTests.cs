using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Transport;
using Xunit;

namespace Kuestenlogik.Surgewave.Client.Tests;

/// <summary>
/// Unit tests for the public SSL / SASL configuration shape exposed by
/// <see cref="SurgewaveClientBuilder"/>. The builder threads the options
/// onto the client and rejects TLS on the native protocol, where it
/// isn't wired yet.
/// </summary>
public class SecurityOptionsTests
{
    private const string DummyCertPem =
        "-----BEGIN CERTIFICATE-----\nABC\n-----END CERTIFICATE-----";
    private const string DummyKeyPem =
        "-----BEGIN PRIVATE KEY-----\nDEF\n-----END PRIVATE KEY-----";

    [Fact]
    public void SslOptions_RecordEquality_WorksOnPemContent()
    {
        var a = new SslOptions { CertificatePem = DummyCertPem, PrivateKeyPem = DummyKeyPem };
        var b = new SslOptions { CertificatePem = DummyCertPem, PrivateKeyPem = DummyKeyPem };
        Assert.Equal(a, b);
    }

    [Fact]
    public void SslOptions_DefaultsAreNullExceptRequired()
    {
        var ssl = new SslOptions
        {
            CertificatePem = DummyCertPem,
            PrivateKeyPem = DummyKeyPem,
        };
        Assert.Null(ssl.Passphrase);
        Assert.Null(ssl.CaCertificatePem);
        Assert.False(ssl.AllowSelfSigned);
    }

    [Fact]
    public void SaslOptions_RoundTripsAllFields()
    {
        var sasl = new SaslOptions
        {
            Mechanism = SaslMechanism.Plain,
            Username = "alice",
            Password = "s3cret",
        };
        Assert.Equal(SaslMechanism.Plain, sasl.Mechanism);
        Assert.Equal("alice", sasl.Username);
        Assert.Equal("s3cret", sasl.Password);
    }

    [Fact]
    public async Task NativeProtocol_RejectsSslWithClearError()
    {
        // Surgewave-native TLS isn't implemented yet; the builder must
        // bail loudly rather than silently fall back to a plaintext
        // connection.
        var builder = SurgewaveClient.Create("localhost:19090")
            .UseSurgewaveProtocol()
            .WithSslPem(DummyCertPem, DummyKeyPem);

        var ex = await Assert.ThrowsAsync<NotSupportedException>(() => builder.BuildAsync());
        Assert.Contains("Surgewave-native", ex.Message, StringComparison.Ordinal);
        Assert.Contains("UseKafkaProtocol", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void SaslOptions_DoNotTellThePassword()
        => Assert.DoesNotContain("s3cret", $"{SaslOptions.From("PLAIN", "alice", "s3cret")}", StringComparison.Ordinal);

    [Theory]
    [InlineData(null, SaslMechanism.Plain)]
    [InlineData("plain", SaslMechanism.Plain)]
    [InlineData("SCRAM-SHA-256", SaslMechanism.ScramSha256)]
    [InlineData("scram-sha-512", SaslMechanism.ScramSha512)]
    public void SaslOptions_AreReadFromSettings(string? mechanism, SaslMechanism expected)
        => Assert.Equal(expected, SaslOptions.From(mechanism, "alice", "s3cret")!.Mechanism);

    [Fact]
    public void SaslOptions_WithoutAUser_AreNone()
        => Assert.Null(SaslOptions.From("PLAIN", "", null));

    [Fact]
    public void SaslOptions_WithAnUnknownMechanism_SayWhichThereAre()
        => Assert.Contains("SCRAM-SHA-512", Assert.ThrowsAny<ArgumentException>(() => SaslOptions.From("DIGEST", "alice", "s3cret")).Message, StringComparison.Ordinal);

    /// <summary>A broker from before the sign-in answers it as it answers what it does not know: that is no wrong password.</summary>
    [Fact]
    public async Task ABrokerThatDoesNotKnowTheSignIn_IsNoWrongPassword()
    {
        await using var client = new SurgewaveNativeClient(new OlderBroker()) { Sasl = SaslOptions.From("PLAIN", "alice", "s3cret") };

        var refused = await Assert.ThrowsAsync<SurgewaveProtocolException>(() => client.ConnectAsync(TestContext.Current.CancellationToken));

        Assert.Equal(SurgewaveErrorCode.InvalidRequest, refused.ErrorCode);
        Assert.Contains("Unknown opcode", refused.Message, StringComparison.Ordinal);
    }

    private sealed class OlderBroker : ISurgewaveTransport
    {
        public SurgewaveTransportType TransportType => SurgewaveTransportType.Tcp;
        public bool IsConnected => true;
        public bool ServerSupportsCompression => false;
        public Task<Exception> ConnectionEnded { get; } = new TaskCompletionSource<Exception>().Task;

        public ValueTask ConnectAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

        public ValueTask<(SurgewaveResponseHeader Header, ReadOnlyMemory<byte> Payload)> SendRequestAsync(
            SurgewaveOpCode opCode, ReadOnlyMemory<byte> payload, bool compress = true, CancellationToken cancellationToken = default)
        {
            var message = System.Text.Encoding.UTF8.GetBytes($"Unknown opcode: {opCode}");
            return ValueTask.FromResult((
                new SurgewaveResponseHeader { OpCode = SurgewaveOpCode.Error, ErrorCode = SurgewaveErrorCode.InvalidRequest },
                (ReadOnlyMemory<byte>)(byte[])[0, (byte)message.Length, .. message]));
        }

        public void RegisterPushHandler(SurgewaveOpCode opCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task> handler) { }
        public void UnregisterPushHandler(SurgewaveOpCode opCode) { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
