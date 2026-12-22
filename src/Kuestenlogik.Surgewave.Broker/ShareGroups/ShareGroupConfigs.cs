using System.Globalization;

namespace Kuestenlogik.Surgewave.Broker.ShareGroups;

/// <summary>
/// The share-group configs of KIP-1240 and KIP-1191: their names, the values a group may set, and what a group runs with — the value it
/// set, else the broker's default (#229).
/// </summary>
internal static class ShareGroupConfigs
{
    public const string DeliveryCountLimit = "share.delivery.count.limit";
    public const string MaxRecordLocks = "share.partition.max.record.locks";
    public const string RenewAcknowledgeEnable = "share.renew.acknowledge.enable";

    /// <summary>The group's dead letter topic (KIP-1191, #193); empty, as by default, for none.</summary>
    public const string DeadLetterTopic = "errors.deadletterqueue.topic.name";

    /// <summary>Whether a dead letter carries the record's key and value.</summary>
    public const string DeadLetterCopyRecord = "errors.deadletterqueue.copy.record.enable";

    /// <summary>Whether the name is one of the share-group configs.</summary>
    public static bool IsKnown(string name) => name is DeliveryCountLimit or MaxRecordLocks or RenewAcknowledgeEnable
        or DeadLetterTopic or DeadLetterCopyRecord;

    /// <summary>Every config with the value the group runs with.</summary>
    public static IReadOnlyList<ShareGroupConfigEntry> Describe(IReadOnlyDictionary<string, string> configs, ShareGroupDefaults defaults)
    {
        return
        [
            Entry(DeliveryCountLimit, defaults.DeliveryCountLimit.ToString(CultureInfo.InvariantCulture)),
            Entry(MaxRecordLocks, defaults.MaxRecordLocks.ToString(CultureInfo.InvariantCulture)),
            Entry(RenewAcknowledgeEnable, defaults.RenewAcknowledgeEnable ? "true" : "false"),
            Entry(DeadLetterTopic, string.Empty),
            Entry(DeadLetterCopyRecord, "false"),
        ];

        ShareGroupConfigEntry Entry(string name, string byDefault) =>
            configs.TryGetValue(name, out var value) ? new(name, value, IsDefault: false) : new(name, byDefault, IsDefault: true);
    }

    /// <summary>Why the value cannot be set, null when it can.</summary>
    public static string? Validate(string name, string? value) => name switch
    {
        DeliveryCountLimit => !int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var count)
            ? $"Config '{name}' must be an integer."
            : count is < 2 or > 10 ? $"Config '{name}' must be between 2 and 10 (KIP-1240 clamp)." : null,
        MaxRecordLocks => !int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var locks)
            ? $"Config '{name}' must be an integer."
            : locks is < 100 or > 10000 ? $"Config '{name}' must be between 100 and 10000 (KIP-1240 clamp)." : null,
        RenewAcknowledgeEnable or DeadLetterCopyRecord => !bool.TryParse(value, out _) ? $"Config '{name}' must be 'true' or 'false'." : null,
        DeadLetterTopic => string.IsNullOrEmpty(value) ? null
            : value.StartsWith("__", StringComparison.Ordinal) ? $"Config '{name}' must not begin with '__'."
            : value is "." or ".." || value.Length > 249 || !value.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-')
                ? $"Config '{name}' must be a valid topic name: up to 249 letters, digits, '.', '_' and '-'." : null,
        _ => $"Config '{name}' is not a recognized share-group config (KIP-1240).",
    };

    /// <summary>The group's limits: what it set, the broker's default for the rest.</summary>
    public static (int DeliveryLimit, int MaxRecordLocks, bool RenewEnabled) Of(
        IReadOnlyDictionary<string, string> configs, ShareGroupDefaults defaults) =>
    (
        configs.TryGetValue(DeliveryCountLimit, out var count) && int.TryParse(count, NumberStyles.Integer, CultureInfo.InvariantCulture, out var c) ? c : defaults.DeliveryCountLimit,
        configs.TryGetValue(MaxRecordLocks, out var locks) && int.TryParse(locks, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? l : defaults.MaxRecordLocks,
        configs.TryGetValue(RenewAcknowledgeEnable, out var renew) && bool.TryParse(renew, out var r) ? r : defaults.RenewAcknowledgeEnable
    );

    /// <summary>The group's dead letter topic, null for none, and whether the letters carry the records.</summary>
    public static (string? Topic, bool CopyRecords) DeadLettersOf(IReadOnlyDictionary<string, string> configs) =>
    (
        configs.TryGetValue(DeadLetterTopic, out var topic) && topic.Length > 0 ? topic : null,
        configs.TryGetValue(DeadLetterCopyRecord, out var copy) && bool.TryParse(copy, out var c) && c
    );
}
