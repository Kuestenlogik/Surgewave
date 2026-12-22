using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests.Fixtures;

/// <summary>
/// Fixture that stands up an in-process OIDC-style IdP (a single-route HttpListener
/// serving a JWKS document) and an embedded Surgewave broker configured with
/// SASL/OAUTHBEARER pointing at it. Tests can <see cref="MintToken"/> to produce
/// freshly-signed JWTs and then exercise the broker over the Kafka wire — no
/// external IdP, no docker, no admin privileges.
/// </summary>
#pragma warning disable CA2213
public sealed class OAuthBearerBrokerFixture : IAsyncLifetime, IDisposable
{
    public const string TestIssuer = "https://idp.test.surgewave";
    public const string TestAudience = "surgewave-broker";
    public const string TestSubject = "alice@example.com";
    private const string KeyId = "surgewave-test-rsa-1";

    private SurgewaveRuntime? _runtime;
    private HttpListener? _jwksListener;
    private CancellationTokenSource? _jwksCts;
    private Task? _jwksTask;
    private RSA? _signingKey;
    private readonly ILoggerFactory _loggerFactory;
    private int _jwksPort;

    private static OAuthBearerBrokerFixture? _instance;

    public static string BootstrapServers =>
        _instance?._runtime?.BootstrapServers ?? throw new InvalidOperationException("OAUTHBEARER broker not started");

    public string JwksUri => $"http://localhost:{_jwksPort}/jwks";
    public string OidcAuthority => $"http://localhost:{_jwksPort}";

    public OAuthBearerBrokerFixture()
    {
        _loggerFactory = TestLogging.CreateConsoleFactory();
    }

    public async ValueTask InitializeAsync()
    {
        _signingKey = RSA.Create(2048);
        StartJwksEndpoint();
        await WaitForJwksReady();

        _runtime = await StartBrokerAsync();

        _instance = this;
    }

    /// <summary>
    /// Mint a freshly-signed JWT against the fixture's RSA key. Tests use this in
    /// the Confluent.Kafka <c>OAuthBearerTokenRefreshHandler</c> callback so the
    /// client never has to talk to a real IdP.
    /// </summary>
    public string MintToken(
        string? issuer = null,
        string? audience = null,
        string? subject = null,
        TimeSpan? lifetime = null)
    {
        if (_signingKey is null)
            throw new InvalidOperationException("Fixture not initialized");

        var now = DateTime.UtcNow;
        var exp = now + (lifetime ?? TimeSpan.FromMinutes(10));

        var key = new RsaSecurityKey(_signingKey) { KeyId = KeyId };
        var creds = new SigningCredentials(key, SecurityAlgorithms.RsaSha256);

        var descriptor = new SecurityTokenDescriptor
        {
            Issuer = issuer ?? TestIssuer,
            Audience = audience ?? TestAudience,
            IssuedAt = now,
            NotBefore = now,
            Expires = exp,
            Subject = new System.Security.Claims.ClaimsIdentity(
            [
                new System.Security.Claims.Claim("sub", subject ?? TestSubject)
            ]),
            SigningCredentials = creds,
        };

        return new JsonWebTokenHandler().CreateToken(descriptor);
    }

    private void StartJwksEndpoint()
    {
        _jwksPort = TestPorts.Reserve();
        _jwksListener = new HttpListener();
        _jwksListener.Prefixes.Add($"http://localhost:{_jwksPort}/");
        _jwksListener.Start();

        _jwksCts = new CancellationTokenSource();
        var token = _jwksCts.Token;
        _jwksTask = Task.Run(async () =>
        {
            while (!token.IsCancellationRequested)
            {
                HttpListenerContext ctx;
                try
                {
                    ctx = await _jwksListener.GetContextAsync().ConfigureAwait(false);
                }
                catch (HttpListenerException) { break; }
                catch (ObjectDisposedException) { break; }

                try
                {
                    var path = ctx.Request.Url?.AbsolutePath;
                    string? body = path switch
                    {
                        "/jwks" => BuildJwksJson(),
                        "/.well-known/openid-configuration" => BuildOidcDiscoveryJson(),
                        _ => null,
                    };

                    if (body is not null)
                    {
                        var bytes = Encoding.UTF8.GetBytes(body);
                        ctx.Response.ContentType = "application/json";
                        ctx.Response.StatusCode = 200;
                        ctx.Response.ContentLength64 = bytes.Length;
                        await ctx.Response.OutputStream.WriteAsync(bytes, token).ConfigureAwait(false);
                    }
                    else
                    {
                        ctx.Response.StatusCode = 404;
                    }
                }
                finally
                {
                    ctx.Response.Close();
                }
            }
        }, token);
    }

    private string BuildOidcDiscoveryJson()
    {
        var doc = new
        {
            issuer = TestIssuer,
            jwks_uri = JwksUri,
            id_token_signing_alg_values_supported = new[] { "RS256" },
            response_types_supported = new[] { "id_token" },
            subject_types_supported = new[] { "public" },
        };
        return JsonSerializer.Serialize(doc);
    }

    private string BuildJwksJson()
    {
        var rsaParams = _signingKey!.ExportParameters(includePrivateParameters: false);
        var n = Base64UrlEncoder.Encode(rsaParams.Modulus!);
        var e = Base64UrlEncoder.Encode(rsaParams.Exponent!);

        var doc = new
        {
            keys = new[]
            {
                new
                {
                    kty = "RSA",
                    use = "sig",
                    alg = "RS256",
                    kid = KeyId,
                    n,
                    e,
                }
            }
        };
        return JsonSerializer.Serialize(doc);
    }

    private async Task WaitForJwksReady(int maxRetries = 30)
    {
        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        for (var i = 0; i < maxRetries; i++)
        {
            try
            {
                var resp = await http.GetAsync(JwksUri);
                if (resp.IsSuccessStatusCode) return;
            }
            catch { /* retry */ }
            await Task.Delay(100);
        }
        throw new InvalidOperationException("JWKS endpoint did not become ready");
    }

    private Task<SurgewaveRuntime> StartBrokerAsync()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Surgewave:DefaultNumPartitions"] = "3",
            ["Surgewave:Security:SaslEnabled"] = "true",
            ["Surgewave:Security:SaslMechanisms:0"] = "OAUTHBEARER",
            ["Surgewave:Security:OAuthBearer:Enabled"] = "true",
            ["Surgewave:Security:OAuthBearer:OidcAuthority"] = OidcAuthority,
            ["Surgewave:Security:OAuthBearer:ValidIssuer"] = TestIssuer,
            ["Surgewave:Security:OAuthBearer:ValidAudiences:0"] = TestAudience,
            ["Surgewave:Security:OAuthBearer:PrincipalClaim"] = "sub",
            // The identity provider of this fixture serves http://localhost; a deployment keeps the default.
            ["Surgewave:Security:OAuthBearer:RequireHttpsMetadata"] = "false",
        }).Build();

        return SurgewaveRuntime.CreateBuilder()
            .WithConfiguration(configuration.GetSection("Surgewave"))
            .WithLogging(_loggerFactory)
            .Build()
            .StartAsync();
    }

    public async ValueTask DisposeAsync()
    {
        if (_instance == this) _instance = null;

        if (_runtime is not null)
            await _runtime.DisposeAsync();

        var jwksCts = Interlocked.Exchange(ref _jwksCts, null);
        jwksCts?.Cancel();
        _jwksListener?.Stop();
        _jwksListener?.Close();
        if (_jwksTask != null)
        {
            try { await _jwksTask; } catch { /* shutting down */ }
        }
        jwksCts?.Dispose();

        _signingKey?.Dispose();
        _loggerFactory.Dispose();
    }

    public void Dispose() => DisposeAsync().GetAwaiter().GetResult();
}

[CollectionDefinition("OAuthBearerBroker")]
public class OAuthBearerBrokerCollection : ICollectionFixture<OAuthBearerBrokerFixture>
{
}
