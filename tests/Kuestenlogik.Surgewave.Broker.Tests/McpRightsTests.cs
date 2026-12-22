using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Mcp;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Protocols.OpenIdConnect;
using Microsoft.IdentityModel.Tokens;
using ModelContextProtocol.Client;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The rights of the caller of an MCP tool while the REST API asks for a token (#355): without a token nothing is
/// answered, with one a reading tool is, and a changing one takes the role that its REST form takes. The call sees
/// the user of the token.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class McpRightsTests : IAsyncLifetime
{
    private const string Issuer = "https://idp.test/realms/surgewave";

    private static readonly SymmetricSecurityKey Key = new(Encoding.UTF8.GetBytes("broker-rest-auth-tests-signing-key-0123456789"));

    private readonly RestApiAuthConfig _config = new() { Enabled = true, Issuer = Issuer };
    private readonly WebApplication _app;

    public McpRightsTests()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.UseTestServer();
        builder.Services.AddSurgewaveRestApiAuth(_config, new OAuth2Config());
        // The keys of the issuer, which a broker fetches from it.
        builder.Services.PostConfigure<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme, options =>
        {
            var issuer = new OpenIdConnectConfiguration { Issuer = Issuer };
            issuer.SigningKeys.Add(Key);
            options.ConfigurationManager = new Microsoft.IdentityModel.Protocols.StaticConfigurationManager<OpenIdConnectConfiguration>(issuer);
        });
        builder.Services.AddGrpc();
        builder.Services.AddSurgewaveMcp();

        _app = builder.Build();
        _app.UseSurgewaveRestApiAuth(_config, new OAuth2Config(), NullLogger.Instance);
        _app.MapGrpcService<Topics>();
        _app.MapSurgewaveMcp(new McpConfig());
    }

    public async ValueTask InitializeAsync() => await _app.StartAsync(TestContext.Current.CancellationToken);

    public ValueTask DisposeAsync() => _app.DisposeAsync();

    [Fact]
    public async Task WithoutATokenTheServerIsClosed()
    {
        using var http = _app.GetTestClient();
        using var content = new StringContent("""{"jsonrpc":"2.0","id":1,"method":"tools/list"}""", Encoding.UTF8, "application/json");
        using var answer = await http.PostAsync(new Uri("/mcp", UriKind.Relative), content, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, answer.StatusCode);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChangingToolTakesTheRoleOfItsRestForm(bool hasRole)
    {
        var ct = TestContext.Current.CancellationToken;
        using var http = _app.GetTestClient();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", Token(hasRole));
        await using var client = await McpClient.CreateAsync(
            new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri("http://localhost/mcp") }, http),
            cancellationToken: ct);

        var read = await client.CallToolAsync("topic_list_topics", cancellationToken: ct);
        Assert.NotEqual(true, read.IsError);
        Assert.Equal("agent", read.StructuredContent!.Value.GetProperty("topics")[0].GetString());

        var changed = await client.CallToolAsync(
            "topic_delete_topic", new Dictionary<string, object?> { ["topic"] = "orders" }, cancellationToken: ct);
        Assert.Equal(!hasRole, changed.IsError == true);
        if (!hasRole)
            Assert.StartsWith("PermissionDenied", Assert.IsType<ModelContextProtocol.Protocol.TextContentBlock>(changed.Content[0]).Text, StringComparison.Ordinal);
    }

    private string Token(bool withRole) => new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
    {
        Issuer = Issuer,
        Subject = new ClaimsIdentity(
        [
            new Claim("preferred_username", "agent"),
            new Claim(_config.RolesClaim, withRole ? _config.RequiredRole : "another-role"),
        ]),
        Expires = DateTime.UtcNow.AddMinutes(5),
        SigningCredentials = new SigningCredentials(Key, SecurityAlgorithms.HmacSha256),
    });

    private sealed class Topics : TopicService.TopicServiceBase
    {
        public override Task<ListTopicsResponse> ListTopics(ListTopicsRequest request, ServerCallContext context) =>
            Task.FromResult(new ListTopicsResponse { Topics = { context.GetHttpContext().User.Identity?.Name ?? "nobody" } });

        public override Task<DeleteTopicResponse> DeleteTopic(DeleteTopicRequest request, ServerCallContext context) =>
            Task.FromResult(new DeleteTopicResponse { Status = new ResponseStatus() });
    }
}
