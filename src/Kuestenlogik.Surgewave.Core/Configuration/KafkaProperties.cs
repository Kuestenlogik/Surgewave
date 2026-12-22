using System.Collections.Frozen;
using System.Globalization;
using System.Text;

namespace Kuestenlogik.Surgewave.Core.Configuration;

/// <summary>
/// Kafka's names of the broker settings, translated to Surgewave's own (#70). A setting has one home, the
/// <c>Surgewave</c> section of the configuration; what a <c>server.properties</c> or a Kafka admin client calls it is
/// looked up here.
/// </summary>
public static class KafkaProperties
{
    private const long MillisecondsPerHour = 3_600_000;

    // A property that says the same as the setting, in the same unit.
    private static readonly FrozenDictionary<string, string> Same = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
    {
        ["broker.id"] = "BrokerId",
        ["node.id"] = "BrokerId",
        ["broker.rack"] = "Rack",
        ["cluster.id"] = "ClusterId",
        ["process.roles"] = "ProcessRoles",
        ["controller.quorum.voters"] = "ControllerQuorumVoters",

        ["socket.send.buffer.bytes"] = "SocketSendBufferBytes",
        ["socket.receive.buffer.bytes"] = "SocketReceiveBufferBytes",
        ["socket.request.max.bytes"] = "MaxRequestSize",
        ["max.connections.per.ip"] = "MaxConnectionsPerIp",
        ["message.max.bytes"] = "MessageMaxBytes",

        ["log.segment.bytes"] = "LogSegmentBytes",
        ["log.retention.hours"] = "LogRetentionHours",
        ["log.retention.bytes"] = "LogRetentionBytes",
        ["log.message.timestamp.before.max.ms"] = "LogMessageTimestampBeforeMaxMs",
        ["log.message.timestamp.after.max.ms"] = "LogMessageTimestampAfterMaxMs",

        ["num.partitions"] = "DefaultNumPartitions",
        ["default.replication.factor"] = "DefaultReplicationFactor",
        ["auto.create.topics.enable"] = "AutoCreateTopics",
        ["min.insync.replicas"] = "MinInSyncReplicas",
        ["unclean.leader.election.enable"] = "UncleanLeaderElectionEnable",
        ["offsets.topic.num.partitions"] = "OffsetsTopicNumPartitions",
        ["offsets.topic.replication.factor"] = "OffsetsTopicReplicationFactor",
        ["transaction.state.log.num.partitions"] = "TransactionStateLogNumPartitions",
        ["transaction.state.log.replication.factor"] = "TransactionStateLogReplicationFactor",
        ["share.coordinator.state.topic.num.partitions"] = "ShareStateTopicNumPartitions",
        ["share.coordinator.state.topic.replication.factor"] = "ShareStateTopicReplicationFactor",

        ["replica.fetch.max.bytes"] = "ReplicaFetchMaxBytes",
        ["replica.fetch.wait.max.ms"] = "ReplicaFetchWaitMaxMs",
        ["replica.lag.time.max.ms"] = "ReplicaLagTimeMaxMs",
        ["replica.lag.max.messages"] = "ReplicaLagMaxMessages",
        ["auto.leader.rebalance.enable"] = "AllowAutoLeaderRebalance",
        ["leader.imbalance.check.interval.seconds"] = "LeaderImbalanceCheckIntervalSeconds",
        ["controlled.shutdown.max.retries"] = "ControlledShutdownMaxRetries",
        ["broker.heartbeat.interval.ms"] = "HeartbeatIntervalMs",
        ["broker.session.timeout.ms"] = "BrokerSessionTimeoutMs",
        ["initial.broker.registration.timeout.ms"] = "InitialBrokerRegistrationTimeoutMs",
        ["controller.quorum.request.timeout.ms"] = "RaftRequestTimeoutMs",

        ["group.initial.rebalance.delay.ms"] = "GroupInitialRebalanceDelayMs",
        ["group.coordinator.background.threads"] = "GroupCoordinatorBackgroundThreads",
        ["group.coordinator.cached.buffer.max.bytes"] = "GroupCoordinatorCachedBufferMaxBytes",
        ["share.coordinator.cached.buffer.max.bytes"] = "ShareCoordinatorCachedBufferMaxBytes",
        ["group.consumer.assignment.interval.ms"] = "ConsumerGroupAssignmentIntervalMs",
        ["group.share.assignment.interval.ms"] = "ShareGroupAssignmentIntervalMs",
        ["group.share.record.lock.duration.ms"] = "ShareRecordLockDurationMs",
        ["group.share.delivery.count.limit"] = "ShareDeliveryCountLimit",
        ["group.share.partition.max.record.locks"] = "SharePartitionMaxRecordLocks",
        ["group.streams.assignment.interval.ms"] = "StreamsGroupAssignmentIntervalMs",
        ["group.streams.session.timeout.ms"] = "StreamsGroupSessionTimeoutMs",
        ["group.streams.heartbeat.interval.ms"] = "StreamsGroupHeartbeatIntervalMs",
        ["group.streams.num.standby.replicas"] = "StreamsGroupNumStandbyReplicas",
        ["transaction.max.timeout.ms"] = "Transactions:MaxTimeoutMs",

        ["quota.producer.default"] = "Quotas:ProducerBytesPerSecond",
        ["quota.consumer.default"] = "Quotas:ConsumerBytesPerSecond",
        ["allow.everyone.if.no.acl.found"] = "Security:AllowIfNoAclFound",
    }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    // A property that is a list, and what separates its elements.
    private static readonly FrozenDictionary<string, (string Setting, char Separator)> Lists =
        new Dictionary<string, (string, char)>(StringComparer.OrdinalIgnoreCase)
        {
            ["super.users"] = ("Security:SuperUsers", ';'),
            ["sasl.enabled.mechanisms"] = ("Security:SaslMechanisms", ','),
            ["group.streams.rack.aware.assignment.tags"] = ("StreamsGroupRackAwareAssignmentTags", ','),
        }.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);

    // The later one wins where several are set, as in Kafka.
    private static readonly (string Name, long Milliseconds)[] Retention =
        [("log.retention.hours", MillisecondsPerHour), ("log.retention.minutes", 60_000), ("log.retention.ms", 1)];

    private static readonly FrozenSet<string> Listeners = FrozenSet.ToFrozenSet(
        ["listeners", "advertised.listeners", "listener.security.protocol.map", "controller.listener.names", "inter.broker.listener.name"],
        StringComparer.OrdinalIgnoreCase);

    /// <summary>The properties that have a setting, by name.</summary>
    public static IReadOnlyCollection<string> Names { get; } =
        [.. Same.Keys.Concat(Lists.Keys).Concat(Retention.Select(r => r.Name)).Concat(Listeners).Append("log.dirs").Append("log.dir")
            .Distinct(StringComparer.OrdinalIgnoreCase).Order(StringComparer.Ordinal)];

    /// <summary>
    /// The setting a property of one value stands for, below the <c>Surgewave</c> section (<c>num.partitions</c> is
    /// <c>DefaultNumPartitions</c>); <c>null</c> for a property that has none.
    /// </summary>
    public static string? SettingOf(string name)
        => Same.TryGetValue(name, out var setting) ? setting
            : IsRetention(name) ? "LogRetentionHours"
            : name.Equals("log.dirs", StringComparison.OrdinalIgnoreCase) || name.Equals("log.dir", StringComparison.OrdinalIgnoreCase) ? "DataDirectory"
            : null;

    /// <summary>What a property's value is as the value of its setting: the retention in milliseconds becomes hours.</summary>
    /// <exception cref="FormatException">The setting cannot express the value.</exception>
    public static string ToSetting(string name, string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        var unit = Array.Find(Retention, r => r.Name.Equals(name, StringComparison.OrdinalIgnoreCase)).Milliseconds;
        if (unit is 0 or MillisecondsPerHour)
            return value;
        if (!long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var number))
            throw new FormatException($"'{name}' must be a numeric value, not '{value}'");
        if (number == -1)
            return "-1";
        if (number <= 0 || number % (MillisecondsPerHour / unit) != 0)
            throw new FormatException($"'{name}' must be a whole number of hours (a multiple of {MillisecondsPerHour / unit}) or -1, not {value}: the retention is kept in hours");
        return (number / (MillisecondsPerHour / unit)).ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>What a setting's value is as the value of a property, the way back from <see cref="ToSetting"/>.</summary>
    public static string FromSetting(string name, string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        var unit = Array.Find(Retention, r => r.Name.Equals(name, StringComparison.OrdinalIgnoreCase)).Milliseconds;
        return unit is 0 or MillisecondsPerHour || !long.TryParse(value, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var hours) || hours < 0
            ? value
            : (hours * (MillisecondsPerHour / unit)).ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>Reads a <c>.properties</c> file as Java does: comments, continued lines, escapes and all three separators.</summary>
    public static IReadOnlyDictionary<string, string> Parse(TextReader reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        var properties = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        while (LogicalLine(reader) is { } line)
        {
            if (line.Length == 0)
                continue;
            var end = 0;
            while (end < line.Length && line[end] is not ('=' or ':') && !IsBlank(line[end]))
                end += line[end] == '\\' ? 2 : 1;
            end = Math.Min(end, line.Length);
            var start = end;
            while (start < line.Length && IsBlank(line[start]))
                start++;
            if (start < line.Length && line[start] is '=' or ':')
                start++;
            while (start < line.Length && IsBlank(line[start]))
                start++;
            properties[Unescape(line[..end])] = Unescape(line[start..]);
        }

        return properties;
    }

    /// <summary>
    /// The settings a set of properties stands for. What has no counterpart is named, and what has one that cannot
    /// express the value is an error.
    /// </summary>
    public static KafkaPropertiesTranslation Translate(IReadOnlyDictionary<string, string> properties)
    {
        ArgumentNullException.ThrowIfNull(properties);
        var given = new Dictionary<string, string>(properties, StringComparer.OrdinalIgnoreCase);
        var settings = new SortedDictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var errors = new List<string>();

        foreach (var (name, value) in given)
        {
            if (IsRetention(name))
                continue;
            if (Same.TryGetValue(name, out var setting))
                settings[setting] = value.Trim();
            else if (Lists.TryGetValue(name, out var list))
                AddList(settings, list.Setting, Split(value, list.Separator));
        }

        if (Retention.LastOrDefault(r => given.ContainsKey(r.Name)).Name is { } retention)
            Try(errors, () => settings["LogRetentionHours"] = ToSetting(retention, given[retention].Trim()));
        if (Conflict(given, "broker.id", "node.id") is { } conflict)
            errors.Add(conflict);

        if (given.TryGetValue("log.dirs", out var directories) || given.TryGetValue("log.dir", out directories))
        {
            var all = Split(directories, ',');
            if (all.Length == 1)
                settings["DataDirectory"] = all[0];
            else
                errors.Add($"'log.dirs' names {all.Length} directories; Surgewave keeps its data in one, 'Surgewave:DataDirectory'");
        }

        TranslateListeners(given, settings, errors);
        var known = Names.ToHashSet(StringComparer.OrdinalIgnoreCase);
        return new KafkaPropertiesTranslation
        {
            Settings = settings,
            Unknown = [.. given.Keys.Where(name => !known.Contains(name)).Order(StringComparer.Ordinal)],
            Errors = errors,
        };
    }

    // The first listener that is no controller listener is the broker's own; every further one goes to Surgewave:Listeners.
    private static void TranslateListeners(Dictionary<string, string> given, SortedDictionary<string, string> settings, List<string> errors)
    {
        var controllers = Split(given.GetValueOrDefault("controller.listener.names", ""), ',').ToHashSet(StringComparer.OrdinalIgnoreCase);
        var protocols = Split(given.GetValueOrDefault("listener.security.protocol.map", ""), ',')
            .Select(pair => pair.Split(':', 2, StringSplitOptions.TrimEntries)).Where(pair => pair.Length == 2)
            .ToDictionary(pair => pair[0], pair => pair[1], StringComparer.OrdinalIgnoreCase);
        var advertised = ParseListeners(given, "advertised.listeners", errors).ToDictionary(l => l.Name, StringComparer.OrdinalIgnoreCase);
        var bound = ParseListeners(given, "listeners", errors);
        if (bound.Count == 0)
            bound = [.. advertised.Values.Select(l => l with { Host = "" })];

        var further = 0;
        var own = true;
        foreach (var listener in bound.Where(l => !controllers.Contains(l.Name)))
        {
            var protocol = protocols.GetValueOrDefault(listener.Name, listener.Name);
            if (protocols.Count > 0 && !protocols.ContainsKey(listener.Name))
                errors.Add($"'listener.security.protocol.map' has no entry for the listener '{listener.Name}'");
            else if (!protocol.Equals("PLAINTEXT", StringComparison.OrdinalIgnoreCase))
                errors.Add($"The listener '{listener.Name}' uses {protocol}. TLS and SASL are set for the broker, in 'Surgewave:Security', and not for one listener");

            // A listener binds an IP address; its name is what clients are told.
            var address = listener.Host switch
            {
                "" => "0.0.0.0",
                _ when listener.Host.Equals("localhost", StringComparison.OrdinalIgnoreCase) => "127.0.0.1",
                _ => listener.Host,
            };
            if (!System.Net.IPAddress.TryParse(address, out var ip))
            {
                errors.Add($"The listener '{listener.Name}' binds '{listener.Host}': name an IP address there, and the host name in 'advertised.listeners'");
                continue;
            }

            var anywhere = ip.Equals(System.Net.IPAddress.Any) || ip.Equals(System.Net.IPAddress.IPv6Any);
            var told = advertised.GetValueOrDefault(listener.Name);
            var host = told is { Host.Length: > 0 } ? told.Host : anywhere ? "" : listener.Host;
            var port = Number(listener.Port);
            var toldPort = told is null ? port : Number(told.Port);
            if (own)
            {
                own = false;
                settings["BindAddress"] = address;
                settings["Port"] = port;
                if (host.Length > 0)
                    settings["Host"] = host;
                if (toldPort != port)
                    errors.Add($"The first listener, '{listener.Name}', is advertised with port {toldPort} and listens on {port}: the broker's own listener has one port. Put it second");
                continue;
            }

            if (host.Length == 0)
                errors.Add($"The listener '{listener.Name}' is not in 'advertised.listeners': clients have to be told a host");
            var section = $"Listeners:{further++}:";
            settings[section + "Name"] = listener.Name;
            settings[section + "BindAddress"] = address;
            settings[section + "Port"] = port;
            settings[section + "AdvertisedHost"] = host;
            settings[section + "AdvertisedPort"] = toldPort;
        }
    }

    private sealed record Listener(string Name, string Host, int Port);

    private static List<Listener> ParseListeners(Dictionary<string, string> given, string property, List<string> errors)
    {
        var listeners = new List<Listener>();
        foreach (var text in Split(given.GetValueOrDefault(property, ""), ','))
        {
            var scheme = text.IndexOf("://", StringComparison.Ordinal);
            var colon = text.LastIndexOf(':');
            if (scheme <= 0 || colon < scheme + 3 || !int.TryParse(text.AsSpan(colon + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var port))
                errors.Add($"'{property}' has '{text}', which is not NAME://host:port");
            else if (listeners.Exists(l => l.Name.Equals(text[..scheme], StringComparison.OrdinalIgnoreCase)))
                errors.Add($"'{property}' names the listener '{text[..scheme]}' twice");
            else
                listeners.Add(new Listener(text[..scheme], text[(scheme + 3)..colon].Trim('[', ']'), port));
        }

        return listeners;
    }

    private static string? Conflict(Dictionary<string, string> given, string first, string second)
        => given.TryGetValue(first, out var one) && given.TryGetValue(second, out var other) && one.Trim() != other.Trim()
            ? $"'{first}' is {one} and '{second}' is {other}: both name the same setting"
            : null;

    private static void AddList(SortedDictionary<string, string> settings, string setting, string[] values)
    {
        for (var i = 0; i < values.Length; i++)
            settings[$"{setting}:{Number(i)}"] = values[i];
    }

    private static void Try(List<string> errors, Action translate)
    {
        try
        {
            translate();
        }
        catch (FormatException error)
        {
            errors.Add(error.Message);
        }
    }

    private static bool IsRetention(string name) => Array.Exists(Retention, r => r.Name.Equals(name, StringComparison.OrdinalIgnoreCase));

    private static string Number(int value) => value.ToString(CultureInfo.InvariantCulture);

    private static string[] Split(string value, char separator)
        => value.Split(separator, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    private static bool IsBlank(char c) => c is ' ' or '\t' or '\f';

    // A line and the ones it is continued on; empty for a comment or a blank line, null at the end.
    private static string? LogicalLine(TextReader reader)
    {
        if (reader.ReadLine() is not { } first)
            return null;
        var line = new StringBuilder(first.TrimStart(' ', '\t', '\f'));
        if (line.Length == 0 || line[0] is '#' or '!')
            return "";
        while (EndsWithOddBackslashes(line))
        {
            line.Length--;
            if (reader.ReadLine() is not { } next)
                break;
            line.Append(next.TrimStart(' ', '\t', '\f'));
        }

        return line.ToString();
    }

    private static bool EndsWithOddBackslashes(StringBuilder line)
    {
        var count = 0;
        while (count < line.Length && line[line.Length - 1 - count] == '\\')
            count++;
        return count % 2 == 1;
    }

    private static string Unescape(string text)
    {
        if (!text.Contains('\\', StringComparison.Ordinal))
            return text;
        var result = new StringBuilder(text.Length);
        for (var i = 0; i < text.Length; i++)
        {
            if (text[i] != '\\' || ++i == text.Length)
            {
                if (i < text.Length)
                    result.Append(text[i]);
                continue;
            }

            if (text[i] == 'u' && i + 4 < text.Length
                && ushort.TryParse(text.AsSpan(i + 1, 4), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var code))
            {
                result.Append((char)code);
                i += 4;
                continue;
            }

            result.Append(text[i] switch { 't' => '\t', 'n' => '\n', 'r' => '\r', 'f' => '\f', var c => c });
        }

        return result.ToString();
    }
}
