using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Broker.ShareGroups;

/// <summary>
/// Tracks the state of a single share group: members, epoch, subscriptions and configs. The share partitions' state,
/// their start offsets among it, is the share coordinator's (#228).
/// Public for JSON-based persistence (KIP-932 9c).
/// </summary>
public sealed class ShareGroupState
{
    /// <summary>Id of the group.</summary>
    [JsonInclude]
    public string GroupId { get; set; } = "";

    /// <summary>Monotonically increasing epoch; bumped on membership or subscription changes.</summary>
    public int GroupEpoch { get; set; } = 1;

    /// <summary>Members keyed by MemberId.</summary>
    public Dictionary<string, ShareGroupMember> Members { get; set; } = [];

    /// <summary>Union of all members' subscribed topic names.</summary>
    public HashSet<string> SubscribedTopics { get; set; } = [];
}

/// <summary>
/// Represents a single member of a share group. Public for JSON persistence.
/// </summary>
public sealed class ShareGroupMember
{
    /// <summary>Id of the member.</summary>
    [JsonInclude]
    public string MemberId { get; set; } = "";

    /// <summary>Rack the member is in; null when it did not say.</summary>
    public string? RackId { get; set; }

    /// <summary>Client id the member gave.</summary>
    public string? ClientId { get; set; }

    /// <summary>Host the member connects from.</summary>
    public string? ClientHost { get; set; }

    /// <summary>Topics the member subscribes to.</summary>
    public List<string> SubscribedTopicNames { get; set; } = [];

    /// <summary>Epoch of the member, which rises with every change to its partitions.</summary>
    public int MemberEpoch { get; set; }

    /// <summary>When the member was heard from last.</summary>
    public DateTime LastHeartbeat { get; set; } = DateTime.UtcNow;
}
