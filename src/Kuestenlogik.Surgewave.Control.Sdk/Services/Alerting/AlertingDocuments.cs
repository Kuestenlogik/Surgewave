using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services.State;

namespace Kuestenlogik.Surgewave.Control.Services.Alerting;

/// <summary>Rules, channels and fired alerts as shared documents, each one of its own.</summary>
public sealed class AlertingDocuments : IStateDocuments<AlertingStateDocument>
{
    private const string Rule = "alert-rules/";
    private const string Channel = "alert-channels/";

    // Hundreds that come and go, and nothing is won by whoever makes one disappear.
    private const string Event = ISharedDocuments.Forgettable + "alerts/";

    /// <inheritdoc/>
    public IReadOnlyList<string> Prefixes { get; } = [Rule, Channel, Event];

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, string> Divide(AlertingStateDocument state)
    {
        ArgumentNullException.ThrowIfNull(state);
        var documents = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var rule in state.Rules)
            documents[Rule + rule.Id] = JsonSerializer.Serialize(rule);
        foreach (var channel in state.Channels)
            documents[Channel + channel.Id] = JsonSerializer.Serialize(channel);
        foreach (var alert in state.Events)
            documents[Event + alert.Id] = JsonSerializer.Serialize(alert);
        return documents;
    }

    /// <inheritdoc/>
    public AlertingStateDocument Assemble(IReadOnlyDictionary<string, string> documents)
    {
        ArgumentNullException.ThrowIfNull(documents);
        return new AlertingStateDocument
        {
            Rules = [.. Of<AlertRule>(documents, Rule).OrderBy(r => r.CreatedAt).ThenBy(r => r.Id, StringComparer.Ordinal)],
            Channels = [.. Of<NotificationChannel>(documents, Channel).OrderBy(c => c.Name, StringComparer.OrdinalIgnoreCase).ThenBy(c => c.Id, StringComparer.Ordinal)],
            Events = [.. Of<AlertEvent>(documents, Event).OrderBy(e => e.FiredAt).ThenBy(e => e.Id, StringComparer.Ordinal)],
        };
    }

    private static IEnumerable<T> Of<T>(IReadOnlyDictionary<string, string> documents, string prefix) =>
        documents.Where(d => d.Key.StartsWith(prefix, StringComparison.Ordinal)).Select(d => JsonSerializer.Deserialize<T>(d.Value)!);
}
