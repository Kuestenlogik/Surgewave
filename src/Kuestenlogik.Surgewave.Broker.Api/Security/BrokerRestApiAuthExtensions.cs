using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.Tokens;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// Wires JWT bearer authentication + a default-deny authorization gate onto the
/// broker's HTTP surface (#37). This closes the "anyone who can reach the
/// broker's HTTP port can manage it" hole while staying config-gated so
/// existing deployments — which run with no HTTP auth — are unaffected.
/// </summary>
public static class BrokerRestApiAuthExtensions
{
    /// <summary>Register JWT bearer auth if REST auth is enabled. No-op otherwise.</summary>
    /// <exception cref="InvalidOperationException">Auth is enabled and no issuer or no audience is configured.</exception>
    public static void AddSurgewaveRestApiAuth(
        this IServiceCollection services,
        RestApiAuthConfig config,
        OAuth2Config oauth2)
    {
        if (!config.Enabled)
            return;

        var issuer = config.Issuer ?? oauth2.Issuer;
        var audience = config.Audience ?? oauth2.Audience;
        var jwksUri = config.JwksUri ?? oauth2.JwksUri;

        // Fail fast rather than stand up a validator that trusts any issuer.
        if (string.IsNullOrWhiteSpace(issuer))
        {
            throw new InvalidOperationException(
                "Surgewave:Security:RestApiAuth is enabled but no issuer is configured. " +
                "Set Surgewave:Security:RestApiAuth:Issuer (or Security:OAuth2:Issuer) to the OIDC issuer URL.");
        }

        // An issuer signs tokens for all its applications. Without an audience one that is meant for another of them would
        // be taken here (#68).
        if (string.IsNullOrWhiteSpace(audience))
        {
            throw new InvalidOperationException(
                "Surgewave:Security:RestApiAuth is enabled but no audience is configured, so that a token for any other " +
                "application of the issuer would be accepted. Set Surgewave:Security:RestApiAuth:Audience (or " +
                "Security:OAuth2:Audience) to the audience the issuer writes into the tokens for this broker.");
        }

        services.AddAuthentication(options =>
            {
                options.DefaultAuthenticateScheme = JwtBearerDefaults.AuthenticationScheme;
                options.DefaultChallengeScheme = JwtBearerDefaults.AuthenticationScheme;
            })
            .AddJwtBearer(options =>
            {
                options.Authority = issuer;
                options.RequireHttpsMetadata = config.RequireHttpsMetadata;
                // Keep the claims as the token names them. Mapped, "roles" becomes the long
                // ClaimTypes.Role URI and RolesClaim never matches, so no caller ever has the role.
                options.MapInboundClaims = false;

                // Prefer an explicit JWKS metadata endpoint when configured;
                // otherwise the authority's OIDC discovery document is used.
                if (!string.IsNullOrEmpty(jwksUri))
                    options.MetadataAddress = jwksUri;

                options.TokenValidationParameters = new TokenValidationParameters
                {
                    ValidateIssuer = true,
                    ValidIssuer = issuer,
                    ValidateAudience = true,
                    ValidAudience = audience,
                    ValidateLifetime = true,
                    ClockSkew = TimeSpan.FromMinutes(config.ClockSkewMinutes),
                    RoleClaimType = config.RolesClaim,
                    NameClaimType = "preferred_username",
                };
            });

        services.AddAuthorization();
    }

    /// <summary>
    /// Insert authentication + the default-deny authorization gate into the
    /// pipeline. Must run before the endpoints are mapped. No-op when disabled.
    /// </summary>
    public static void UseSurgewaveRestApiAuth(
        this WebApplication app,
        RestApiAuthConfig config,
        OAuth2Config oauth2,
        ILogger logger)
    {
        if (!config.Enabled)
            return;

        // Route first, so that the gate can ask the resolved endpoint what it takes. Then
        // authenticate so context.User is populated before the gate reads it.
        app.UseRouting();
        app.UseAuthentication();

        var policy = new RestApiAuthPolicy(config);
        app.Use(async (context, next) =>
        {
            var decision = policy.Evaluate(
                context.Request.Path.Value ?? "/",
                RequestRights.Of(context),
                context.User.Identity?.IsAuthenticated == true,
                context.User.IsInRole);

            switch (decision)
            {
                case RestApiAuthDecision.Unauthenticated:
                    context.Response.StatusCode = StatusCodes.Status401Unauthorized;
                    return;
                case RestApiAuthDecision.Forbidden:
                    context.Response.StatusCode = StatusCodes.Status403Forbidden;
                    return;
                default:
                    await next();
                    break;
            }
        });

        logger.LogInformation(
            "  - REST API auth:       enabled (default-deny; changes require the role of their area or '{Role}')", config.RequiredRole);
    }
}
