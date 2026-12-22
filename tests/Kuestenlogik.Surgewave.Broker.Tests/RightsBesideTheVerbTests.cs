using System.Net;
using System.Net.Http.Headers;
using System.Net.WebSockets;
using System.Security.Claims;
using System.Text;
using Grpc.Core;
using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Server.Calls;
using Kuestenlogik.Surgewave.Api.Mcp;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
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
/// The rights of a caller whose request does not say with its verb what it does, while the REST API asks for a token:
/// a tool of the MCP server is called with a POST (#355), a WebSocket opened with a GET (#352). Without a token nothing
/// is answered, with one what reads is, and what changes something takes the role that its REST form takes. The call
/// sees the user of the token.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RightsBesideTheVerbTests : IAsyncLifetime
{
    private const string Issuer = "https://idp.test/realms/surgewave";

    private static readonly SymmetricSecurityKey Key = new(Encoding.UTF8.GetBytes("broker-rest-auth-tests-signing-key-0123456789"));

    private readonly RestApiAuthConfig _config = new() { Enabled = true, Issuer = Issuer, Audience = "surgewave-broker" };
    private readonly WebApplication _app;

    public RightsBesideTheVerbTests()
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
        _app.UseWebSockets();
        _app.MapGrpcService<Topics>();
        _app.MapGrpcService<Records>();
        _app.MapGrpcService<Readings>();
        _app.MapGrpcOverWebSocket([]);
        _app.MapSurgewaveMcp(new McpConfig());
        // As the WebSocket adapter maps the one it writes with.
        _app.MapGet("/ws/produce", () => "written").WithMetadata(new ActsAs(HttpMethods.Post));
        _app.MapGet("/ws/consume", () => "read");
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

    [Theory]
    [InlineData(false, "/v3/streams/producer/produce-batch", 4007)]
    [InlineData(true, "/v3/streams/producer/produce-batch", 1000)]
    [InlineData(false, "/v3/streams/consumer/consume-stream", 1000)]
    public async Task AStreamThatWritesTakesTheRole(bool hasRole, string path, int closed)
    {
        var ct = TestContext.Current.CancellationToken;
        var client = _app.GetTestServer().CreateWebSocketClient();
        client.ConfigureRequest = request => request.Headers.Authorization = $"Bearer {Token(hasRole)}";

        using var socket = await client.ConnectAsync(new Uri($"ws://localhost{path}"), ct);
        await socket.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, ct);
        while ((await socket.ReceiveAsync(new byte[4096], ct)).MessageType != WebSocketMessageType.Close)
        {
        }

        Assert.Equal(closed, (int?)socket.CloseStatus);
    }

    [Fact]
    public async Task WithoutATokenNoStreamIsOpened()
    {
        var client = _app.GetTestServer().CreateWebSocketClient();

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.ConnectAsync(
            new Uri("ws://localhost/v3/streams/consumer/consume-stream"), TestContext.Current.CancellationToken));
    }

    [Theory]
    [InlineData(false, "/ws/produce", HttpStatusCode.Forbidden)]
    [InlineData(true, "/ws/produce", HttpStatusCode.OK)]
    [InlineData(false, "/ws/consume", HttpStatusCode.OK)]
    public async Task AnEndpointThatWritesWithAGetTakesTheRole(bool hasRole, string path, HttpStatusCode expected)
    {
        using var http = _app.GetTestClient();
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", Token(hasRole));
        using var answer = await http.GetAsync(new Uri(path, UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(expected, answer.StatusCode);
    }

    private string Token(bool withRole) => new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
    {
        Issuer = Issuer,
        Audience = _config.Audience,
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

    private sealed class Records : ProducerService.ProducerServiceBase
    {
        public override Task<ProduceBatchResponse> ProduceBatch(
            IAsyncStreamReader<ProduceRequest> requestStream, ServerCallContext context) =>
            Task.FromResult(new ProduceBatchResponse());
    }

    // Reads until the caller ends the call, as a broker does.
    private sealed class Readings : ConsumerService.ConsumerServiceBase
    {
        public override Task ConsumeStream(
            IAsyncStreamReader<ConsumeStreamControl> requestStream,
            IServerStreamWriter<ConsumeResponse> responseStream,
            ServerCallContext context) =>
            Task.Delay(Timeout.Infinite, context.CancellationToken);
    }
}
