using System.Collections.Concurrent;
using System.Text.Json;
using Kuestenlogik.Surgewave.Broker.Configuration;
using Kuestenlogik.Surgewave.Core.Configuration;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Broker;

/// <summary>
/// Event args for config change events.
/// </summary>
public sealed class ConfigChangedEventArgs : EventArgs
{
    /// <summary>Name of the setting.</summary>
    public required string Name { get; init; }

    /// <summary>Value it had; null for the default.</summary>
    public string? OldValue { get; init; }

    /// <summary>Value it has; null for the default.</summary>
    public string? NewValue { get; init; }
}

/// <summary>
/// Manages dynamic broker configuration that can be modified at runtime via AlterConfigs API.
/// Dynamic configs take precedence over static configs from appsettings.json.
/// </summary>
/// <remarks>
/// A setting goes by its own name, the path below the <c>Surgewave</c> section (<c>DefaultNumPartitions</c>,
/// <c>Quotas:ProducerBytesPerSecond</c>), and by Kafka's (<c>num.partitions</c>). Both name the same override, which is
/// kept under the setting's own name (#70).
/// </remarks>
public sealed class DynamicBrokerConfig : IDynamicBrokerConfig
{
    private readonly ConcurrentDictionary<string, string> _dynamicConfigs = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, string> _configuredValues = new(StringComparer.OrdinalIgnoreCase);
    private readonly BrokerConfig _staticConfig;
    private readonly ILogger<DynamicBrokerConfig> _logger;
    private readonly string _configFilePath;

    /// <summary>
    /// Set of broker configs that can be modified at runtime.
    /// These are considered "dynamic" configs - changes take effect immediately without restart.
    /// </summary>
    public static readonly HashSet<string> DynamicConfigKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        // Network tuning (safe to change at runtime)
        "socket.send.buffer.bytes",
        "socket.receive.buffer.bytes",
        "max.connections.per.ip",

        // Log retention (changes apply to new segments)
        "log.retention.hours",
        "log.retention.ms",
        "log.retention.bytes",
        "log.segment.bytes",

        // Timestamps of produced records, where the topic has no bound of its own
        "log.message.timestamp.before.max.ms",
        "log.message.timestamp.after.max.ms",

        // Topic defaults (affect new topics)
        "num.partitions",
        "default.replication.factor",
        "auto.create.topics.enable",
        "min.insync.replicas",

        // Message limits
        "message.max.bytes",
        "replica.fetch.max.bytes",

        // Replication tuning
        "replica.lag.time.max.ms",
        "replica.lag.max.messages",
        "replica.fetch.wait.max.ms",

        // Controller/leader settings
        "auto.leader.rebalance.enable",
        "leader.imbalance.check.interval.seconds",

        // Quota settings
        "quota.producer.default",
        "quota.consumer.default",

        // Background thread pool sizes
        "background.threads",

        // KIP-1161 — num.replica.fetchers has a new lower bound of 1.
        // Surgewave registers it as a dynamic config so admins can tune it
        // via IncrementalAlterConfigs; the lower bound is enforced in
        // ValidateConfigValue.
        "num.replica.fetchers",

        // Request handling
        "queued.max.requests",
        "request.timeout.ms",

        // Metadata
        "metadata.max.age.ms",

        // Compression
        "compression.type"
    };

    /// <summary>
    /// Read-only broker configs that require restart to change.
    /// </summary>
    public static readonly HashSet<string> ReadOnlyConfigKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "broker.id",
        "node.id",
        "listeners",
        "advertised.listeners",
        "log.dirs",
        "log.dir",
        "cluster.id"
    };

    /// <summary>The settings that can be changed at runtime, by their own names.</summary>
    public static IReadOnlySet<string> DynamicSettings { get; } = SettingsOf(DynamicConfigKeys);

    /// <summary>The settings that are shown and need a restart to change, by their own names.</summary>
    public static IReadOnlySet<string> ReadOnlySettings { get; } =
        SettingsOf(ReadOnlyConfigKeys.Where(key => key is not ("listeners" or "advertised.listeners")).Append("process.roles"));

    private static HashSet<string> SettingsOf(IEnumerable<string> kafkaNames)
        => kafkaNames.Select(KafkaProperties.SettingOf).OfType<string>().ToHashSet(StringComparer.OrdinalIgnoreCase);

    // What an override is kept under. Some of Kafka's names are taken and have no setting; they keep theirs.
    private static string KeyOf(string name) => KafkaProperties.SettingOf(name) ?? name;

    // Explicit interface forwarders exposing the static allow/deny key sets as
    // instance members (the static/instance name collision requires explicit impl).
    IReadOnlySet<string> IDynamicBrokerConfig.DynamicConfigKeys => DynamicConfigKeys;
    IReadOnlySet<string> IDynamicBrokerConfig.ReadOnlyConfigKeys => ReadOnlyConfigKeys;

    /// <summary>
    /// Event raised when a config is changed.
    /// </summary>
    public event EventHandler<ConfigChangedEventArgs>? ConfigChanged;

    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    /// <summary>Creates the dynamic broker configuration.</summary>
    public DynamicBrokerConfig(BrokerConfig staticConfig, ILogger<DynamicBrokerConfig> logger)
    {
        _staticConfig = staticConfig;
        _logger = logger;
        _configFilePath = Path.Combine(staticConfig.DataDirectory, "dynamic-config.json");

        // Load persisted dynamic configs on startup
        LoadPersistedConfigs();
    }

    /// <summary>
    /// Get the effective value for a config, checking dynamic overrides first.
    /// </summary>
    public string? GetConfig(string name)
        => _dynamicConfigs.TryGetValue(KeyOf(name), out var overridden)
            ? KafkaProperties.FromSetting(name, overridden)
            : GetStaticConfigValue(name);

    /// <summary>
    /// Set a dynamic config value. Returns error message if config is read-only or invalid.
    /// </summary>
    public string? SetConfig(string name, string? value)
    {
        var key = KeyOf(name);
        if (ReadOnlyConfigKeys.Contains(name) || ReadOnlySettings.Contains(key))
        {
            return $"Config '{name}' is read-only and requires broker restart to change";
        }

        if (!DynamicConfigKeys.Contains(name) && !DynamicSettings.Contains(key))
        {
            return $"Config '{name}' is not a recognized broker config";
        }

        var validationError = ValidateConfigValue(name, value);
        if (validationError != null)
        {
            return validationError;
        }

        var oldValue = GetConfig(name);

        if (value == null)
        {
            // Remove the override and go back to what was configured
            if (_dynamicConfigs.TryRemove(key, out _) && _configuredValues.TryRemove(key, out var configured))
            {
                BrokerSettings.Write(_staticConfig, key, configured);
            }
        }
        else
        {
            Override(key, KafkaProperties.ToSetting(name, value));
        }

        // Persist changes
        PersistConfigs();

        _logger.LogInformation("Broker config '{Name}' changed from '{OldValue}' to '{NewValue}'",
            name, oldValue, value);

        ConfigChanged?.Invoke(this, new ConfigChangedEventArgs { Name = name, OldValue = oldValue, NewValue = value });

        return null;
    }

    /// <summary>
    /// Get all dynamic config overrides, by the settings' own names.
    /// </summary>
    public IReadOnlyDictionary<string, string> GetDynamicConfigs()
    {
        return _dynamicConfigs.ToDictionary(kvp => kvp.Key, kvp => kvp.Value, StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Check if a config has been dynamically overridden.
    /// </summary>
    public bool IsDynamicallySet(string name)
    {
        return _dynamicConfigs.ContainsKey(KeyOf(name));
    }

    // Keeps the override and puts it into the configuration the broker reads; what was configured is remembered for the
    // day the override is removed.
    private void Override(string key, string value)
    {
        if (BrokerSettings.Read(_staticConfig, key) is { } configured)
        {
            _configuredValues.TryAdd(key, configured);
            BrokerSettings.Write(_staticConfig, key, value);
        }

        _dynamicConfigs[key] = value;
    }

    /// <summary>
    /// Get the static config value from BrokerConfig.
    /// </summary>
    private string? GetStaticConfigValue(string name) => name.ToLowerInvariant() switch
    {
        "listeners" => _staticConfig.DescribeListeners(),
        "advertised.listeners" => _staticConfig.DescribeAdvertisedListeners(),
        "cluster.id" or "clusterid" => _staticConfig.ResolvedClusterId,
        "broker.rack" or "rack" => _staticConfig.Rack ?? "",
        _ => BrokerSettings.Read(_staticConfig, KeyOf(name)) is { } value ? KafkaProperties.FromSetting(name, value) : null,
    };

    private string? ValidateConfigValue(string name, string? value)
    {
        if (value == null)
        {
            return null; // Null means "revert to default"
        }

        // The rules are written for Kafka's names; a setting's own name has the same ones.
        var lowerName = (DynamicConfigKeys.Contains(name)
            ? name
            : DynamicConfigKeys.FirstOrDefault(key => string.Equals(KafkaProperties.SettingOf(key), name, StringComparison.OrdinalIgnoreCase)) ?? name).ToLowerInvariant();

        // Numeric validations
        if (lowerName.EndsWith(".bytes", StringComparison.Ordinal) || lowerName.EndsWith(".ms", StringComparison.Ordinal) ||
            lowerName.EndsWith(".seconds", StringComparison.Ordinal) || lowerName.EndsWith(".hours", StringComparison.Ordinal) ||
            lowerName == "num.partitions" || lowerName == "default.replication.factor" ||
            lowerName == "min.insync.replicas" || lowerName == "max.connections.per.ip" ||
            lowerName == "num.replica.fetchers" ||
            lowerName.EndsWith(".messages", StringComparison.Ordinal) || lowerName.EndsWith(".threads", StringComparison.Ordinal))
        {
            if (!long.TryParse(value, out var numValue))
            {
                return $"Config '{name}' must be a numeric value";
            }

            // Validate specific ranges
            if (lowerName == "num.partitions" && numValue < 1)
            {
                return $"Config '{name}' must be at least 1";
            }
            if (lowerName == "default.replication.factor" && numValue < 1)
            {
                return $"Config '{name}' must be at least 1";
            }
            if (lowerName == "min.insync.replicas" && numValue < 1)
            {
                return $"Config '{name}' must be at least 1";
            }
            // KIP-1161 — num.replica.fetchers has a new lower bound of 1.
            // Setting it to 0 silently disabled replica fetching pre-1161;
            // upstream now rejects that at config-bind time.
            if (lowerName == "num.replica.fetchers" && numValue < 1)
            {
                return $"Config '{name}' must be at least 1";
            }
            if (lowerName.StartsWith("log.message.timestamp.", StringComparison.Ordinal) && numValue < 0)
            {
                return $"Config '{name}' must be at least 0";
            }
            if (lowerName.EndsWith(".bytes", StringComparison.Ordinal) && numValue < 0 && numValue != -1)
            {
                return $"Config '{name}' must be non-negative or -1 (unlimited)";
            }
        }

        // Boolean validations
        if (lowerName.EndsWith(".enable", StringComparison.Ordinal) || lowerName.StartsWith("auto.", StringComparison.Ordinal))
        {
            if (!bool.TryParse(value, out _))
            {
                return $"Config '{name}' must be 'true' or 'false'";
            }
        }

        // Compression type validation
        if (lowerName == "compression.type")
        {
            var validTypes = new[] { "none", "gzip", "snappy", "lz4", "zstd", "producer" };
            if (!validTypes.Contains(value.ToLowerInvariant()))
            {
                return $"Config '{name}' must be one of: {string.Join(", ", validTypes)}";
            }
        }

        try
        {
            return BrokerSettings.Problem(_staticConfig, KeyOf(name), KafkaProperties.ToSetting(name, value)) is { } problem
                ? $"Config '{name}': {problem}"
                : null;
        }
        catch (FormatException error)
        {
            return $"Config {error.Message}";
        }
    }

    private void LoadPersistedConfigs()
    {
        if (!File.Exists(_configFilePath))
        {
            return;
        }

        try
        {
            var json = File.ReadAllText(_configFilePath);
            var configs = JsonSerializer.Deserialize<Dictionary<string, string>>(json);

            if (configs != null)
            {
                foreach (var kvp in configs)
                {
                    // Until 0.7 the file had Kafka's names. One of those may hold a value that is refused now.
                    if ((DynamicConfigKeys.Contains(kvp.Key) || DynamicSettings.Contains(kvp.Key)) && ValidateConfigValue(kvp.Key, kvp.Value) is null)
                    {
                        Override(KeyOf(kvp.Key), KafkaProperties.ToSetting(kvp.Key, kvp.Value));
                    }
                }

                _logger.LogInformation("Loaded {Count} dynamic broker configs from {Path}",
                    configs.Count, _configFilePath);
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to load dynamic broker configs from {Path}", _configFilePath);
        }
    }

    private void PersistConfigs()
    {
        try
        {
            var directory = Path.GetDirectoryName(_configFilePath);
            if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
            {
                Directory.CreateDirectory(directory);
            }

            var json = JsonSerializer.Serialize(
                _dynamicConfigs.ToDictionary(kvp => kvp.Key, kvp => kvp.Value),
                JsonOptions);

            File.WriteAllText(_configFilePath, json);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to persist dynamic broker configs to {Path}", _configFilePath);
        }
    }
}
