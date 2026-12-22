using System.Security.Claims;
using System.Text;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Startup-guard tests for broker REST auth registration (#37): enabling auth
/// without an issuer must fail fast rather than stand up a validator that trusts
/// any issuer; a token's roles claim gives the caller the role; disabling it registers nothing.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class BrokerRestApiAuthExtensionsTests
{
    [Fact]
    public void Enabled_WithoutIssuer_ThrowsAtStartup()
    {
        var services = new ServiceCollection();
        var config = new RestApiAuthConfig { Enabled = true }; // no issuer, no OAuth2 fallback

        var ex = Assert.Throws<InvalidOperationException>(
            () => services.AddSurgewaveRestApiAuth(config, new OAuth2Config()));
        Assert.Contains("issuer", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Enabled_WithOAuth2IssuerFallback_DoesNotThrow()
    {
        var services = new ServiceCollection();
        var config = new RestApiAuthConfig { Enabled = true };
        var oauth2 = new OAuth2Config { Issuer = "https://idp.test/realms/surgewave", Audience = "surgewave-broker" };

        services.AddSurgewaveRestApiAuth(config, oauth2);

        Assert.Contains(services, s => s.ServiceType == typeof(Microsoft.AspNetCore.Authentication.IAuthenticationService));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(" ")]
    public void Enabled_WithoutAudience_ThrowsAtStartup(string? audience)
    {
        var config = new RestApiAuthConfig { Enabled = true, Issuer = "https://idp.test/realms/surgewave", Audience = audience };

        var ex = Assert.Throws<InvalidOperationException>(
            () => new ServiceCollection().AddSurgewaveRestApiAuth(config, new OAuth2Config()));
        Assert.Contains("RestApiAuth:Audience", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ATokenForAnotherApplicationOfTheIssuerIsRefused()
    {
        var (options, parameters, config) = Validation();

        var result = await Assert.Single(options.TokenHandlers).ValidateTokenAsync(Token(config, "another-application"), parameters);

        Assert.False(result.IsValid);
        Assert.IsType<SecurityTokenInvalidAudienceException>(result.Exception);
    }

    [Fact]
    public async Task TokenWithTheRolesClaim_GivesTheCallerTheRequiredRole()
    {
        var (options, parameters, config) = Validation();

        // The handler the broker validates with, as JwtBearer configures it.
        var result = await Assert.Single(options.TokenHandlers).ValidateTokenAsync(Token(config, config.Audience!), parameters);

        Assert.True(result.IsValid, result.Exception?.Message);
        Assert.True(new ClaimsPrincipal(result.ClaimsIdentity).IsInRole(config.RequiredRole));
    }

    [Fact]
    public void Disabled_RegistersNothing()
    {
        var services = new ServiceCollection();

        services.AddSurgewaveRestApiAuth(new RestApiAuthConfig { Enabled = false }, new OAuth2Config());

        Assert.DoesNotContain(services, s => s.ServiceType == typeof(Microsoft.AspNetCore.Authentication.IAuthenticationService));
    }

    private static readonly SymmetricSecurityKey Key = new(Encoding.UTF8.GetBytes("broker-rest-auth-tests-signing-key-0123456789"));

    private static (JwtBearerOptions Options, TokenValidationParameters Parameters, RestApiAuthConfig Config) Validation()
    {
        var config = new RestApiAuthConfig { Enabled = true, Issuer = "https://idp.test/realms/surgewave", Audience = "surgewave-broker" };
        var services = new ServiceCollection();
        services.AddSurgewaveRestApiAuth(config, new OAuth2Config());
        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptionsMonitor<JwtBearerOptions>>().Get(JwtBearerDefaults.AuthenticationScheme);
        var parameters = options.TokenValidationParameters.Clone();
        parameters.IssuerSigningKey = Key;
        return (options, parameters, config);
    }

    private static string Token(RestApiAuthConfig config, string audience) => new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
    {
        Issuer = config.Issuer,
        Audience = audience,
        Subject = new ClaimsIdentity([new Claim("preferred_username", "admin"), new Claim(config.RolesClaim, config.RequiredRole)]),
        Expires = DateTime.UtcNow.AddMinutes(5),
        SigningCredentials = new SigningCredentials(Key, SecurityAlgorithms.HmacSha256),
    });
}
