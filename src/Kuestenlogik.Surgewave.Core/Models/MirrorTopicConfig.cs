namespace Kuestenlogik.Surgewave.Core.Models;

/// <summary>
/// What makes a topic a mirror (#7): two entries in its configuration, which the broker writes and no client may.
/// </summary>
/// <remarks>
/// The configuration is what every broker of a cluster has of a topic and has again after a restart, so a mirror is
/// one on all of them, and stays one. It used to be a flag in the memory of the broker that had created it.
/// </remarks>
public static class MirrorTopicConfig
{
    /// <summary>What the names of all entries of the broker's own begin with.</summary>
    public const string Prefix = "surgewave.mirror.";

    /// <summary>The cluster link the topic is mirrored over. A topic that has it is read-only.</summary>
    public const string Link = Prefix + "link";

    /// <summary>The topic's name in the remote cluster.</summary>
    public const string Source = Prefix + "source";

    /// <summary>Whether <paramref name="name"/> is an entry only the broker writes.</summary>
    public static bool IsReserved(string name) => name.StartsWith(Prefix, StringComparison.OrdinalIgnoreCase);
}

/// <summary>Records were to be written to a mirror topic, which only its cluster link writes to (#7).</summary>
public sealed class TopicReadOnlyException(string topic) : InvalidOperationException(RefusalFor(topic))
{
    /// <summary>The mirror topic.</summary>
    public string Topic { get; } = topic;

    /// <summary>What a producer is told.</summary>
    public static string RefusalFor(string topic) => $"Cannot append records to read-only mirror topic '{topic}'";
}

/// <summary>A client asked for a configuration entry that only the broker writes (#7).</summary>
public sealed class ReservedTopicConfigException(string name)
    : ArgumentException($"The configuration '{name}' is set by the broker and cannot be changed")
{
    /// <summary>The entry.</summary>
    public string ConfigName { get; } = name;
}
