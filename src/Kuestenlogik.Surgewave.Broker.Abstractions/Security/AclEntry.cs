using System.Collections.Concurrent;
using System.Net;
using System.Text.RegularExpressions;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>
/// Represents an Access Control List entry for Kafka authorization.
/// Based on Kafka's ACL model (KIP-11).
/// </summary>
public sealed record AclEntry
{
    /// <summary>
    /// Cache for compiled regex patterns to avoid recompilation on every match.
    /// </summary>
    private static readonly ConcurrentDictionary<string, Regex> RegexCache = new();

    /// <summary>
    /// Timeout for regex matching to prevent ReDoS attacks.
    /// </summary>
    private static readonly TimeSpan RegexTimeout = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// The networks parsed from <see cref="Host"/>, <c>null</c> for one that is none.
    /// </summary>
    private static readonly ConcurrentDictionary<string, IPNetwork?> NetworkCache = new(StringComparer.Ordinal);

    /// <summary>
    /// The principal this ACL applies to (e.g., "User:alice", "User:*")
    /// </summary>
    public required string Principal { get; init; }

    /// <summary>
    /// The host from which access is allowed/denied: an IP address, a network in CIDR notation
    /// ("10.0.0.0/8", "fd00::/8"; KIP-1276), or "*" for any host
    /// </summary>
    public string Host { get; init; } = "*";

    /// <summary>
    /// The type of resource this ACL applies to
    /// </summary>
    public required AclResourceType ResourceType { get; init; }

    /// <summary>
    /// The name of the resource (topic name, group ID, etc.)
    /// "*" matches all resources of the type
    /// </summary>
    public required string ResourceName { get; init; }

    /// <summary>
    /// Pattern type for resource name matching
    /// </summary>
    public AclPatternType PatternType { get; init; } = AclPatternType.Literal;

    /// <summary>
    /// The operation being authorized
    /// </summary>
    public required AclOperation Operation { get; init; }

    /// <summary>
    /// Whether access is allowed or denied
    /// </summary>
    public required AclPermission Permission { get; init; }

    /// <inheritdoc/>
    public override string ToString() =>
        $"(principal={Principal}, host={Host}, resource={ResourceType}:{PatternType}:{ResourceName}, operation={Operation}, permission={Permission})";

    /// <summary>
    /// Check if this ACL matches the given resource and operation
    /// </summary>
    public bool Matches(string principal, string host, AclResourceType resourceType, string resourceName, AclOperation operation)
    {
        if (!MatchesPrincipal(principal))
            return false;

        if (!MatchesHost(host))
            return false;

        if (ResourceType != resourceType)
            return false;

        if (!MatchesResource(resourceName))
            return false;

        if (Operation != AclOperation.All && Operation != operation)
            return false;

        return true;
    }

    private bool MatchesPrincipal(string principal) =>
        Principal is "User:*" or "*" ||
        string.Equals(Principal, principal, StringComparison.OrdinalIgnoreCase);

    private bool MatchesHost(string host)
    {
        if (Host == "*" || string.Equals(Host, host, StringComparison.OrdinalIgnoreCase))
            return true;

        if (!Host.Contains('/', StringComparison.Ordinal))
        {
            // A listener on both address families names an IPv4 client by its mapped address.
            return host.StartsWith("::ffff:", StringComparison.OrdinalIgnoreCase)
                && TryParseClient(host, out var mapped)
                && IPAddress.TryParse(Host, out var configured)
                && configured.Equals(mapped);
        }

        // A network nobody can read restricts nothing it could be held to, so it fails closed: a rule that allows
        // does not apply, and one that denies applies to every host. Validate refuses it when the rule is made.
        if (NetworkCache.GetOrAdd(Host, ParseNetwork) is not { } network)
            return Permission == AclPermission.Deny;

        // As in Kafka, the whole range counts, the network's own address and the broadcast address included.
        return TryParseClient(host, out var client) && network.Contains(client);
    }

    private static IPNetwork? ParseNetwork(string text) =>
        IPNetwork.TryParse(text, out var network) ? network : null;

    private static bool TryParseClient(string host, out IPAddress address)
    {
        if (!IPAddress.TryParse(host, out address!))
            return false;
        if (address.IsIPv4MappedToIPv6)
            address = address.MapToIPv4();
        return true;
    }

    private bool MatchesResource(string resourceName) =>
        PatternType switch
        {
            AclPatternType.Literal => ResourceName == "*" ||
                string.Equals(ResourceName, resourceName, StringComparison.OrdinalIgnoreCase),
            AclPatternType.Prefixed => resourceName.StartsWith(ResourceName, StringComparison.OrdinalIgnoreCase),
            AclPatternType.Suffix => resourceName.EndsWith(ResourceName, StringComparison.OrdinalIgnoreCase),
            AclPatternType.Regex => MatchesRegex(resourceName),
            _ => false
        };

    private bool MatchesRegex(string resourceName)
    {
        try
        {
            var regex = RegexCache.GetOrAdd(ResourceName, pattern =>
                new Regex(pattern, RegexOptions.Compiled | RegexOptions.IgnoreCase, RegexTimeout));
            return regex.IsMatch(resourceName);
        }
        catch (RegexMatchTimeoutException)
        {
            // Pattern took too long - treat as no match for safety
            return false;
        }
        catch (ArgumentException)
        {
            // Invalid regex pattern - treat as no match
            return false;
        }
    }

    /// <summary>
    /// Validate the ACL entry. Returns null if valid, error message if invalid.
    /// </summary>
    public string? Validate()
    {
        if (string.IsNullOrWhiteSpace(Principal))
            return "Principal is required";

        if (string.IsNullOrWhiteSpace(ResourceName))
            return "ResourceName is required";

        if (Host.Contains('/', StringComparison.Ordinal) && ParseNetwork(Host) is null)
            return $"Invalid host '{Host}': not a network in CIDR notation, such as 10.0.0.0/8 or fd00::/8";

        if (PatternType == AclPatternType.Regex)
        {
            try
            {
                _ = new Regex(ResourceName, RegexOptions.Compiled | RegexOptions.IgnoreCase, RegexTimeout);
            }
            catch (ArgumentException ex)
            {
                return $"Invalid regex pattern: {ex.Message}";
            }
        }

        return null;
    }
}

/// <summary>
/// Pattern types for matching resource names
/// </summary>
public enum AclPatternType
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any pattern type.</summary>
    Any = 1,

    /// <summary>In a filter: every pattern that covers the given name, whatever its type.</summary>
    Match = 2,

    /// <summary>The name is compared as a whole, <c>*</c> stands for all names.</summary>
    Literal = 3,

    /// <summary>The name has to begin with the pattern.</summary>
    Prefixed = 4,
    /// <summary>
    /// Suffix matching - resource name must end with the pattern
    /// </summary>
    Suffix = 5,
    /// <summary>
    /// Regex matching - resource name must match the regex pattern
    /// </summary>
    Regex = 6
}

/// <summary>
/// Permission types
/// </summary>
public enum AclPermission
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: allowed as well as denied.</summary>
    Any = 1,

    /// <summary>The operation is denied. This outweighs any entry that allows it.</summary>
    Deny = 2,

    /// <summary>The operation is allowed.</summary>
    Allow = 3
}
