using Kuestenlogik.Surgewave.Client.Library;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Transport;
using Xunit;

namespace Kuestenlogik.Surgewave.Client.Abstractions.Tests;

/// <summary>
/// A library that was compiled against the contracts alone, in an application without the package of the client (#115).
/// </summary>
[Trait("Category", "Unit")]
public sealed class WithoutTheClientTests
{
    [Fact]
    public async Task TheMissingPackageIsNamed()
    {
        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => Mailbox.OpenAsync("localhost:9092", "letters", TestContext.Current.CancellationToken));

        Assert.Contains("'Kuestenlogik.Surgewave.Client'", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AClientOfTheApplicationsOwnGetsWhatTheBuilderWasTold()
    {
        var provider = new Recording();
        SurgewaveClientBuilder.Provider = provider;
        try
        {
            await Assert.ThrowsAsync<NotImplementedException>(() => new SurgewaveClientBuilder("one:1,two:2")
                .UseKafkaProtocol()
                .WithClientId("me")
                .WithTransport(SurgewaveTransportType.Tcp)
                .WithConnectTimeout(TimeSpan.FromSeconds(3))
                .WithSasl(SaslMechanism.Plain, "user", "word")
                .WithSslPem("cert", "key")
                .BuildAsync(TestContext.Current.CancellationToken));
        }
        finally
        {
            SurgewaveClientBuilder.Provider = null;
        }

        var asked = Assert.IsType<SurgewaveClientSettings>(provider.Asked);
        Assert.Equal("one:1,two:2", asked.BootstrapServers);
        Assert.Equal(ProtocolType.Kafka, asked.Protocol);
        Assert.Equal("me", asked.ClientId);
        Assert.Equal(SurgewaveTransportType.Tcp, asked.Transport);
        Assert.Equal(TimeSpan.FromSeconds(3), asked.ConnectTimeout);
        Assert.Equal("user", asked.Sasl?.Username);
        Assert.Equal("cert", asked.Ssl?.CertificatePem);
    }

    private sealed class Recording : ISurgewaveClientProvider
    {
        public SurgewaveClientSettings? Asked { get; private set; }

        public Task<ISurgewaveClient> ConnectAsync(SurgewaveClientSettings settings, CancellationToken cancellationToken)
        {
            Asked = settings;
            throw new NotImplementedException();
        }
    }
}
