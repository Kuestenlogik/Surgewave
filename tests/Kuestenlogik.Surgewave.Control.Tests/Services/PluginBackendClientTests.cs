using System.Net;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Services;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

/// <summary>
/// The pages for tenants (#35) and data products (#36) against the REST API that docs/reference/rest-api-reference.md
/// describes: what they send, what they read, and that a broker without the plugin is told from one that refuses.
/// </summary>
public sealed class PluginBackendClientTests : IDisposable
{
    private readonly Broker _broker = new();
    private readonly HttpClient _http;

    public PluginBackendClientTests() => _http = new HttpClient(_broker) { BaseAddress = new Uri("http://broker") };

    public void Dispose()
    {
        _http.Dispose();
        _broker.Dispose();
    }

    [Fact]
    public async Task ABrokerWithoutThePluginHasNoTenantsAndNoCatalog()
    {
        var ct = TestContext.Current.CancellationToken;

        Assert.Null(await new TenantApiClient(_http).ListAsync(ct));
        Assert.Null(await new DataMeshApiClient(_http).ListAsync(ct));
    }

    [Theory]
    [InlineData(HttpStatusCode.Forbidden, "", "role")]
    [InlineData(HttpStatusCode.InternalServerError, "<html>", "500")]
    [InlineData(HttpStatusCode.Conflict, """{"message":"Tenant 'acme' already exists."}""", "already exists")]
    public async Task ARefusalIsAnErrorWithItsReason(HttpStatusCode status, string body, string expected)
    {
        var ct = TestContext.Current.CancellationToken;
        _broker.Answers["GET /api/tenants"] = _broker.Answers["POST /api/tenants"] = (status, body);
        var client = new TenantApiClient(_http);

        var reading = await Assert.ThrowsAsync<InvalidOperationException>(() => client.ListAsync(ct));
        var changing = await Assert.ThrowsAsync<InvalidOperationException>(() => client.CreateAsync(new NewTenant("acme", "Acme", []), ct));

        Assert.Contains(expected, reading.Message, StringComparison.Ordinal);
        Assert.Contains(expected, changing.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TenantsComeWithTheNumberOfTheirNamespaces()
    {
        _broker.Answers["GET /api/tenants"] = (HttpStatusCode.OK,
            """[{"id":"acme","name":"Acme","adminPrincipals":["User:alice"],"quota":{"maxNamespaces":10,"maxTopicsPerNamespace":100},"enabled":true}]""");
        _broker.Answers["GET /api/tenants/acme/quota"] = (HttpStatusCode.OK,
            """{"allowed":true,"reason":null,"usage":{"namespaceCount":3,"topicCount":7}}""");

        var tenant = Assert.Single((await new TenantApiClient(_http).ListAsync(TestContext.Current.CancellationToken))!);

        Assert.Equal(("acme", "Acme", true, 3, 10), (tenant.Id, tenant.Name, tenant.Enabled, tenant.NamespaceCount, tenant.Quota!.MaxNamespaces));
        Assert.Equal(["User:alice"], tenant.AdminPrincipals);
    }

    [Fact]
    public async Task ANamespaceIsSentWithItsTenantAndPolicy()
    {
        var ct = TestContext.Current.CancellationToken;
        _broker.Answers["POST /api/tenants/acme/namespaces"] = (HttpStatusCode.Created, "{}");
        _broker.Answers["GET /api/tenants/acme/namespaces"] = (HttpStatusCode.OK,
            """[{"tenantId":"acme","name":"billing","policy":{"retentionPeriod":"2.00:00:00","defaultPartitions":6,"defaultReplicationFactor":3,"allowedPrincipals":[]},"enabled":true}]""");
        var client = new TenantApiClient(_http);

        await client.CreateNamespaceAsync("acme", "billing", new NewNamespacePolicy(TimeSpan.FromHours(48), 6, 3, ["User:bob"]), ct);
        var read = Assert.Single(await client.ListNamespacesAsync("acme", ct));

        using var sent = JsonDocument.Parse(_broker.Bodies[0]);
        Assert.Equal("acme", sent.RootElement.GetProperty("tenantId").GetString());
        Assert.Equal("billing", sent.RootElement.GetProperty("name").GetString());
        Assert.Equal("2.00:00:00", sent.RootElement.GetProperty("policy").GetProperty("retentionPeriod").GetString());
        Assert.Equal(6, sent.RootElement.GetProperty("policy").GetProperty("defaultPartitions").GetInt32());
        Assert.Equal(TimeSpan.FromHours(48), read.Policy!.RetentionPeriod);
    }

    [Theory]
    [InlineData("1")]
    [InlineData("\"Published\"")]
    public async Task TheStatusOfAProductIsReadAsNumberAndAsName(string status)
    {
        _broker.Answers["GET /api/data-mesh/products"] = (HttpStatusCode.OK,
            $$$"""[{"id":"orders","name":"Orders","topicName":"orders","owner":"shop","domain":"sales","status":{{{status}}},"contract":{"contactEmail":"shop@example.com"},"tags":{"tier":"gold"},"consumers":["bi"],"latestQuality":{"overallScore":97.5,"meetsSlo":true}}]""");

        var product = Assert.Single((await new DataMeshApiClient(_http).ListAsync(TestContext.Current.CancellationToken))!);

        Assert.Equal(DataProductStatus.Published, product.Status);
        Assert.Equal((97.5, true), (product.LatestQuality!.OverallScore, product.LatestQuality.MeetsSlo));
        Assert.Equal("gold", product.Tags!["tier"]);
    }

    [Fact]
    public async Task AProductIsPublishedHeldAgainstItsContractAndRemoved()
    {
        var ct = TestContext.Current.CancellationToken;
        const string path = "/api/data-mesh/products/a%2Fb";
        _broker.Answers[$"POST {path}/publish"] = (HttpStatusCode.NoContent, "");
        _broker.Answers[$"POST {path}/validate"] = (HttpStatusCode.OK, """{"isValid":false,"violations":["too old"]}""");
        _broker.Answers[$"DELETE {path}"] = (HttpStatusCode.NoContent, "");
        var client = new DataMeshApiClient(_http);

        await client.PublishAsync("a/b", ct);
        var validation = await client.ValidateAsync("a/b", ct);
        await client.DeleteAsync("a/b", ct);

        Assert.False(validation.IsValid);
        Assert.Equal(["too old"], validation.Violations);
        Assert.Equal([$"POST {path}/publish", $"POST {path}/validate", $"DELETE {path}"], _broker.Asked);
    }

    // Answers what it was told to, and everything else with 404, as a broker without the plugin.
    private sealed class Broker : HttpMessageHandler
    {
        public Dictionary<string, (HttpStatusCode Status, string Body)> Answers { get; } = [];

        public List<string> Asked { get; } = [];

        public List<string> Bodies { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var asked = $"{request.Method} {request.RequestUri!.AbsolutePath}";
            Asked.Add(asked);
            if (request.Content is not null)
                Bodies.Add(await request.Content.ReadAsStringAsync(cancellationToken));
            var (status, body) = Answers.GetValueOrDefault(asked, (HttpStatusCode.NotFound, ""));
            return new HttpResponseMessage(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
        }
    }
}
