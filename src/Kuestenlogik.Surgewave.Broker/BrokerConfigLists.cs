using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Reads <see cref="BrokerConfig"/> so that a list which is configured is that list. The configuration binder appends
/// to the default of an array: <c>"SaslMechanisms": ["PLAIN"]</c> became PLAIN twice, with which the broker does not
/// start, and <c>["SCRAM-SHA-256"]</c> left PLAIN switched on beside it.
/// </summary>
public static class BrokerConfigLists
{
    /// <summary>The configuration of <paramref name="section"/>, or the defaults where it has none.</summary>
    public static BrokerConfig Read(IConfiguration section)
    {
        var config = section.Get<BrokerConfig>() ?? new BrokerConfig();
        Apply(section, config);
        return config;
    }

    /// <summary>Replaces the lists of <paramref name="config"/> that have a default and are configured.</summary>
    public static void Apply(IConfiguration section, BrokerConfig config)
    {
        ArgumentNullException.ThrowIfNull(section);
        ArgumentNullException.ThrowIfNull(config);
        var security = section.GetSection(nameof(BrokerConfig.Security));
        if (security.GetSection(nameof(SecurityConfig.SaslMechanisms)).Get<string[]>() is { Length: > 0 } mechanisms)
            config.Security.SaslMechanisms = mechanisms;
        if (security.GetSection(nameof(SecurityConfig.OAuth2)).GetSection(nameof(OAuth2Config.AllowedAlgorithms))
                .Get<string[]>() is { Length: > 0 } algorithms)
            config.Security.OAuth2.AllowedAlgorithms = algorithms;
    }
}
