using Kuestenlogik.Surgewave.Control.Models;

namespace Kuestenlogik.Surgewave.Control.Services.Alerting;

/// <summary>
/// Server-side alerting engine: holds rules, channels and the alert history,
/// evaluates rules against broker state and dispatches notifications. State is
/// persisted by Control, so alerts fire without an open browser.
/// </summary>
public interface IAlertingService
{
    /// <summary>Raised after any state change (rule/channel edits, fired/acked/resolved alerts).</summary>
    event Action? Changed;

    /// <summary>When the evaluation loop last ran; null before the first run.</summary>
    DateTime? LastEvaluatedAt { get; }

    /// <summary>Whether any rules exist — lets the evaluation worker skip idle cycles.</summary>
    bool HasRules { get; }

    /// <summary>The rules.</summary>
    IReadOnlyList<AlertRule> GetRules();

    /// <summary>The channels.</summary>
    IReadOnlyList<NotificationChannel> GetChannels();

    /// <summary>The events, newest first.</summary>
    IReadOnlyList<AlertEvent> GetEvents();

    /// <summary>Stores the rules; whether that worked.</summary>
    /// <param name="rules">The rules as they were edited.</param>
    /// <param name="loaded">The rules as they were before the edit. What somebody else has added or changed since is
    /// kept then; without it the edited rules replace all.</param>
    bool SaveRules(IEnumerable<AlertRule> rules, IEnumerable<AlertRule>? loaded = null);

    /// <summary>Stores the channels, in the same way as <see cref="SaveRules"/>.</summary>
    bool SaveChannels(IEnumerable<NotificationChannel> channels, IEnumerable<NotificationChannel>? loaded = null);

    /// <summary>Notes that somebody has seen an event; false when it does not exist.</summary>
    bool Acknowledge(string eventId, string acknowledgedBy);

    /// <summary>Notes that somebody has seen all events, and returns how many were new to them.</summary>
    int AcknowledgeAll(string acknowledgedBy);

    /// <summary>Marks an event as over; false when it does not exist.</summary>
    bool Resolve(string eventId);

    /// <summary>Remove resolved events from the history; returns how many were removed.</summary>
    int ClearResolvedHistory();

    /// <summary>
    /// Evaluate all enabled rules against the given broker state, persist any
    /// fired alerts and dispatch notifications.
    /// </summary>
    Task EvaluateAsync(
        MetricsSnapshot metrics,
        IReadOnlyList<ConsumerGroupLag> lags,
        bool brokerReachable,
        CancellationToken cancellationToken = default);

    /// <summary>Send a test notification to a channel; returns whether delivery succeeded.</summary>
    Task<bool> SendTestAsync(NotificationChannel channel, CancellationToken cancellationToken = default);
}
