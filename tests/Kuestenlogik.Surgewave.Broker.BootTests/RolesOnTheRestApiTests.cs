using System.Buffers.Text;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// What a token may do on the REST and gRPC API of the shipped broker (#66, #68): read whatever its roles, and change what
/// its role is for. The issuer is a small one of this test, asked by the broker for its keys.
/// </summary>
[Trait("Category", "Integration")]
public sealed class RolesOnTheRestApiTests
{
    private const string Audience = "surgewave-broker";
    private static readonly string[] s_roles =
    [
        "surgewave-topics", "surgewave-connectors", "surgewave-pipelines", "surgewave-acl", "surgewave-schemas",
        "surgewave-quotas", "surgewave-plugins", "surgewave-clients", "surgewave-admin",
    ];

    // Verb, path, and the roles beside the administrator's; null where any token is enough. An empty body is a bad request
    // to most of them, so that nothing comes of the ones that are let through.
    private static readonly (string Verb, string Path, string? Roles)[] s_requests =
    [
        ("GET", "/v3/topics", null),
        ("GET", "/admin/quotas/config", null),
        ("POST", "/v3/consumers/fetch", null),
        ("POST", "/subjects/orders", null),
        ("POST", "/compatibility/subjects/orders/versions/latest", null),
        ("POST", "/api/sql/execute", null),
        ("POST", "/api/intent/resolve", null),
        ("POST", "/api/partitions/reassign/validate", null),
        ("POST", "/api/cluster/upgrade/check", null),
        ("POST", "/v3/topics", "surgewave-topics"),
        ("DELETE", "/v3/consumer-groups/nobody", "surgewave-topics"),
        ("POST", "/api/consumer-groups/nobody/offsets", "surgewave-topics"),
        ("POST", "/api/intent/create", "surgewave-topics"),
        ("POST", "/api/queue/none/purge", "surgewave-topics"),
        ("POST", "/api/kv/buckets", "surgewave-topics"),
        ("DELETE", "/api/kv/buckets/none/keys/one", "surgewave-topics surgewave-clients"),
        ("POST", "/admin/messages/none", "surgewave-topics surgewave-clients"),
        ("POST", "/v3/topics/none/records", "surgewave-topics surgewave-clients"),
        ("POST", "/v3/consumer-groups/nobody/heartbeat", "surgewave-clients"),
        ("POST", "/v3/transactions/none/end", "surgewave-clients"),
        ("POST", "/v3/acls", "surgewave-acl"),
        ("PUT", "/v3/quotas/config", "surgewave-quotas"),
        ("PUT", "/admin/quotas/config", "surgewave-quotas"),
        ("PUT", "/api/quotas/bandwidth/client/none", "surgewave-quotas"),
        ("POST", "/subjects/orders/versions", "surgewave-schemas"),
        ("PUT", "/config", "surgewave-schemas"),
        ("POST", "/v3/schema-registry/subjects/orders/versions", "surgewave-schemas"),
        ("PUT", "/v3/connectors/none/pause", "surgewave-connectors"),
        ("DELETE", "/api/pipelines/none", "surgewave-pipelines"),
        ("POST", "/api/plugins/upload", "surgewave-plugins"),
        ("DELETE", "/api/plugins/trusted-keys/none", ""),
        ("POST", "/api/plugins/repositories", ""),
        ("PUT", "/v3/brokers/1/configs", ""),
        ("DELETE", "/api/partitions/reassign/none", ""),
        ("DELETE", "/v3/quorum/voters/77", ""),
    ];

    [Fact(Timeout = 180_000)]
    public async Task ATokenChangesWhatItsRoleIsFor()
    {
        var ct = TestContext.Current.CancellationToken;
        using var key = RSA.Create(2048);
        using var issuer = new HttpListener();
        var url = $"http://127.0.0.1:{TestPorts.Reserve()}/";
        issuer.Prefixes.Add(url);
        issuer.Start();
        var serving = ServeAsync(issuer, url, key);

        var dataDir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct,
                "--Surgewave:Security:RestApiAuth:Enabled=true",
                $"--Surgewave:Security:RestApiAuth:Issuer={url}",
                $"--Surgewave:Security:RestApiAuth:Audience={Audience}",
                "--Surgewave:Security:RestApiAuth:RequireHttpsMetadata=false");
            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };

            Assert.Equal(HttpStatusCode.Unauthorized, await AskAsync(http, "GET", "/v3/topics", null, ct));
            Assert.Equal(HttpStatusCode.Unauthorized,
                await AskAsync(http, "GET", "/v3/topics", Token(key, url, "another-application", "surgewave-admin"), ct));

            var wrong = new List<string>();
            foreach (var role in s_roles)
            {
                var token = Token(key, url, Audience, role);
                foreach (var (verb, path, roles) in s_requests)
                {
                    var allowed = roles is null || role == "surgewave-admin" || roles.Split(' ').Contains(role);
                    var status = await AskAsync(http, verb, path, token, ct);
                    if (status == HttpStatusCode.Unauthorized || allowed != (status != HttpStatusCode.Forbidden))
                        wrong.Add($"{role}: {verb} {path} answered {(int)status}");
                }
            }
            Assert.True(wrong.Count == 0, string.Join('\n', wrong) + "\n" + broker.Dump());

            // Over gRPC as over REST.
            using var grpc = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.SecondEndpointPort}") };
            const string topics = "/klsurgewave.TopicService/";
            Assert.Equal(HttpStatusCode.OK, await CallAsync(grpc, topics + "ListTopics", Token(key, url, Audience, "none"), ct));
            Assert.Equal(HttpStatusCode.OK, await CallAsync(grpc, topics + "DeleteTopic", Token(key, url, Audience, "surgewave-topics"), ct));
            Assert.Equal(HttpStatusCode.Forbidden, await CallAsync(grpc, topics + "DeleteTopic", Token(key, url, Audience, "surgewave-acl"), ct));
            Assert.Equal(HttpStatusCode.OK,
                await CallAsync(grpc, "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo", Token(key, url, Audience, "none"), ct));
        }
        finally
        {
            issuer.Stop();
            await serving;
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static async Task<HttpStatusCode> AskAsync(HttpClient http, string verb, string path, string? token, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(new HttpMethod(verb), path);
        if (verb is "POST" or "PUT")
            request.Content = new StringContent("{}", Encoding.UTF8, "application/json");
        if (token is not null)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var answer = await http.SendAsync(request, ct);
        return answer.StatusCode;
    }

    // One call with an empty message.
    private static async Task<HttpStatusCode> CallAsync(HttpClient http, string path, string token, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, path)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(new byte[5]),
        };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
        request.Headers.TE.Add(new TransferCodingWithQualityHeaderValue("trailers"));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        using var answer = await http.SendAsync(request, ct);
        return answer.StatusCode;
    }

    private static string Token(RSA key, string issuer, string audience, string role)
    {
        var expires = DateTimeOffset.UtcNow.AddMinutes(10).ToUnixTimeSeconds();
        var signed = Encoded("""{"alg":"RS256","typ":"JWT","kid":"boot-test"}""") + "." + Encoded(JsonSerializer.Serialize(
            new { iss = issuer, aud = audience, sub = "somebody", exp = expires, roles = new[] { role } }));
        var signature = key.SignData(Encoding.ASCII.GetBytes(signed), HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        return $"{signed}.{Base64Url.EncodeToString(signature)}";

        static string Encoded(string json) => Base64Url.EncodeToString(Encoding.UTF8.GetBytes(json));
    }

    private static async Task ServeAsync(HttpListener listener, string url, RSA key)
    {
        var parameters = key.ExportParameters(false);
        var keys = JsonSerializer.SerializeToUtf8Bytes(new
        {
            keys = new[]
            {
                new
                {
                    kty = "RSA", use = "sig", alg = "RS256", kid = "boot-test",
                    n = Base64Url.EncodeToString(parameters.Modulus), e = Base64Url.EncodeToString(parameters.Exponent),
                },
            },
        });
        var discovery = JsonSerializer.SerializeToUtf8Bytes(new { issuer = url, jwks_uri = url + "keys" });
        try
        {
            while (true)
            {
                var context = await listener.GetContextAsync();
                context.Response.ContentType = "application/json";
                await context.Response.OutputStream.WriteAsync(context.Request.Url?.AbsolutePath == "/keys" ? keys : discovery);
                context.Response.Close();
            }
        }
        catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException)
        {
            // Stopped at the end of the test.
        }
    }
}
