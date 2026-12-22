using System.Net;
using System.Text;
using Kuestenlogik.Surgewave.Control.Services;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

/// <summary>What the License page gets from a broker that answers, answers wrongly or does not answer (#136).</summary>
public sealed class LicenseApiClientTests
{
    [Fact]
    public async Task TheStatusIsReadAsTheBrokerSendsIt()
    {
        var broker = new Broker(Ok("""{"edition":"Enterprise","licensedTo":"Acme","expiresAt":"2027-03-01T00:00:00+00:00","hasProvider":true}"""));

        var status = await broker.Client.GetStatusAsync(TestContext.Current.CancellationToken);

        Assert.Equal("/api/license/status", broker.Path);
        Assert.NotNull(status);
        Assert.Equal("Enterprise", status.Edition);
        Assert.Equal("Acme", status.LicensedTo);
        Assert.Equal(new DateTimeOffset(2027, 3, 1, 0, 0, 0, TimeSpan.Zero), status.ExpiresAt);
        Assert.True(status.HasProvider);
    }

    [Fact]
    public async Task ThePluginsAreReadAsTheBrokerSendsThem()
    {
        var broker = new Broker(Ok("""[{"featureId":"F","displayName":"D","requiresLicense":true,"isActive":false,"isLicensed":true}]"""));

        var row = Assert.Single(await broker.Client.GetPluginsAsync(TestContext.Current.CancellationToken));

        Assert.Equal("/api/license/plugins", broker.Path);
        Assert.Equal(("F", "D", true, false, true), (row.FeatureId, row.DisplayName, row.RequiresLicense, row.IsActive, row.IsLicensed));
    }

    [Theory]
    [InlineData("unreachable")]
    [InlineData("error")]
    [InlineData("malformed")]
    [InlineData("null")]
    public async Task ABrokerWithoutAnAnswerIsNoStatusAndNoPlugins(string answer)
    {
        var broker = new Broker(answer switch
        {
            "unreachable" => () => throw new HttpRequestException("connection refused"),
            "error" => () => new HttpResponseMessage(HttpStatusCode.InternalServerError),
            "malformed" => Ok("<html>"),
            _ => Ok("null"),
        });

        Assert.Null(await broker.Client.GetStatusAsync(TestContext.Current.CancellationToken));
        Assert.Empty(await broker.Client.GetPluginsAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task ACallThatIsCancelledSaysSo()
    {
        var broker = new Broker(Ok("null"));
        var cancelled = new CancellationToken(canceled: true);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => broker.Client.GetStatusAsync(cancelled));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => broker.Client.GetPluginsAsync(cancelled));
    }

    private static Func<HttpResponseMessage> Ok(string json)
        => () => new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/json") };

    private sealed class Broker : HttpMessageHandler
    {
        private readonly Func<HttpResponseMessage> _answer;

        public Broker(Func<HttpResponseMessage> answer)
        {
            _answer = answer;
            Client = new LicenseApiClient(new HttpClient(this) { BaseAddress = new Uri("https://broker.test/") });
        }

        public LicenseApiClient Client { get; }

        public string? Path { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Path = request.RequestUri!.AbsolutePath;
            return Task.FromResult(_answer());
        }
    }
}
