namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// Pure authorization decision for the broker's HTTP surface, extracted from the
/// middleware so it is unit-testable. Default-deny: every path is protected
/// except the anonymous allowlist, so gRPC (/v3, raw gRPC), Schema Registry
/// (/subjects, …) and REST (/admin, /api) are all covered by construction.
/// Default-deny is also what keeps plugin-mapped paths covered: the Bowire
/// workbench moved out of this host into a plugin, and its /bowire routes stay
/// protected without anyone remembering to add them here — an allowlist would
/// have silently exposed them the moment the plugin was installed.
/// Protected paths require authentication, and a change takes a role as well: the
/// administrator's, or one that <see cref="RequestRights"/> names for it.
/// </summary>
public sealed class RestApiAuthPolicy
{
    private readonly RestApiAuthConfig _config;

    /// <summary>Creates the policy from the configuration of the REST API's authentication.</summary>
    public RestApiAuthPolicy(RestApiAuthConfig config) => _config = config;

    /// <summary>
    /// Decides whether a request to the path may go ahead: open paths always, others for a signed-in caller who, for
    /// a change, holds a fitting role.
    /// </summary>
    public RestApiAuthDecision Evaluate(string path, RequestRights rights, bool isAuthenticated, Func<string, bool> isInRole)
    {
        ArgumentNullException.ThrowIfNull(rights);
        ArgumentNullException.ThrowIfNull(isInRole);
        if (!IsProtected(path))
            return RestApiAuthDecision.Allow;

        if (!isAuthenticated)
            return RestApiAuthDecision.Unauthenticated;

        return !rights.Changes || isInRole(_config.RequiredRole) || rights.Roles.Any(isInRole)
            ? RestApiAuthDecision.Allow
            : RestApiAuthDecision.Forbidden;
    }

    /// <summary>Everything is protected except the explicit anonymous allowlist (default-deny).</summary>
    public bool IsProtected(string path) =>
        !_config.AnonymousPathPrefixes.Any(prefix => MatchesPrefix(path, prefix));

    // Segment-boundary match so "/health" matches "/health" and "/health/ready"
    // but not "/health-internal".
    private static bool MatchesPrefix(string path, string prefix)
    {
        if (!path.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            return false;
        return path.Length == prefix.Length || path[prefix.Length] == '/';
    }
}
