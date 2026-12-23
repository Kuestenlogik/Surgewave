using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services.State;

namespace Kuestenlogik.Surgewave.Control.Services.Alerting;

/// <summary>
/// Default <see cref="IAlertingService"/> implementation. Singleton: all Blazor
/// circuits and the background evaluation worker share one state, stored on
/// every mutation in the file of this instance or where all instances see it (#67).
/// </summary>
public sealed class AlertingService : IAlertingService
{
    private const int MaxHistoryEntries = 500;

    private readonly StateHolder<AlertingStateDocument> _state;
    private readonly AlertNotificationDispatcher _dispatcher;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<AlertingService>? _logger;

    // Rate-based rules (throughput, error rate) diff successive snapshots. Only
    // the single worker thread calls EvaluateAsync, so this needs no lock.
    private MetricsSnapshot? _previousMetrics;

    // Fired while the shared state could not be written, which is when a broker is down. They are stored with the next
    // evaluation, and count for the cooldown until then.
    private volatile IReadOnlyList<AlertEvent> _unsaved = [];

    /// <summary>Creates the service over a store.</summary>
    public AlertingService(
        IStateStore<AlertingStateDocument> store,
        AlertNotificationDispatcher dispatcher,
        TimeProvider? timeProvider = null,
        ILogger<AlertingService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _dispatcher = dispatcher;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _state = new StateHolder<AlertingStateDocument>(store, DeepClone);
        _state.Changed += () => Changed?.Invoke();
    }

    /// <inheritdoc/>
    public event Action? Changed;

    /// <inheritdoc/>
    public DateTime? LastEvaluatedAt { get; private set; }

    /// <inheritdoc/>
    public bool HasRules => _state.Current.Rules.Count > 0;

    /// <inheritdoc/>
    public IReadOnlyList<AlertRule> GetRules() => DeepClone(_state.Current.Rules);

    /// <inheritdoc/>
    public IReadOnlyList<NotificationChannel> GetChannels() => DeepClone(_state.Current.Channels);

    /// <inheritdoc/>
    public IReadOnlyList<AlertEvent> GetEvents() => DeepClone(_state.Current.Events.Concat(_unsaved).ToList());

    /// <inheritdoc/>
    public bool SaveRules(IEnumerable<AlertRule> rules, IEnumerable<AlertRule>? loaded = null)
    {
        var edited = DeepClone(rules.ToList());
        return _state.Update(state =>
        {
            state.Rules = Merge(state.Rules, edited, loaded, r => r.Id);
            return true;
        }).Stored;
    }

    /// <inheritdoc/>
    public bool SaveChannels(IEnumerable<NotificationChannel> channels, IEnumerable<NotificationChannel>? loaded = null)
    {
        var edited = DeepClone(channels.ToList());
        return _state.Update(state =>
        {
            state.Channels = Merge(state.Channels, edited, loaded, c => c.Id);
            return true;
        }).Stored;
    }

    /// <inheritdoc/>
    public bool Acknowledge(string eventId, string acknowledgedBy)
    {
        var update = _state.Update(state =>
        {
            var alert = state.Events.FirstOrDefault(e => e.Id == eventId);
            if (alert is null || alert.AcknowledgedAt is not null)
                return false;

            alert.AcknowledgedAt = _timeProvider.GetUtcNow().UtcDateTime;
            alert.AcknowledgedBy = acknowledgedBy;
            return true;
        });
        return update is (true, true);
    }

    /// <inheritdoc/>
    public int AcknowledgeAll(string acknowledgedBy)
    {
        var acknowledged = 0;
        var update = _state.Update(state =>
        {
            var pending = state.Events.Where(e => !e.IsResolved && e.AcknowledgedAt is null).ToList();
            foreach (var alert in pending)
            {
                alert.AcknowledgedAt = _timeProvider.GetUtcNow().UtcDateTime;
                alert.AcknowledgedBy = acknowledgedBy;
            }
            acknowledged = pending.Count;
            return acknowledged > 0;
        });
        return update.Stored ? acknowledged : 0;
    }

    /// <inheritdoc/>
    public bool Resolve(string eventId)
    {
        var update = _state.Update(state =>
        {
            var alert = state.Events.FirstOrDefault(e => e.Id == eventId);
            if (alert is null || alert.IsResolved)
                return false;

            alert.IsResolved = true;
            alert.ResolvedAt = _timeProvider.GetUtcNow().UtcDateTime;
            return true;
        });
        return update is (true, true);
    }

    /// <inheritdoc/>
    public int ClearResolvedHistory()
    {
        var removed = 0;
        var update = _state.Update(state => (removed = state.Events.RemoveAll(e => e.IsResolved)) > 0);
        return update.Stored ? removed : 0;
    }

    /// <inheritdoc/>
    public async Task EvaluateAsync(
        MetricsSnapshot metrics,
        IReadOnlyList<ConsumerGroupLag> lags,
        bool brokerReachable,
        CancellationToken cancellationToken = default)
    {
        var rates = MetricsRates.Between(_previousMetrics, metrics, brokerReachable);
        if (brokerReachable)
            _previousMetrics = metrics;

        var now = _timeProvider.GetUtcNow().UtcDateTime;
        LastEvaluatedAt = now;
        var current = _state.Current;
        var channels = DeepClone(current.Channels);
        List<(AlertEvent Alert, List<string> ChannelIds)> fired = [];
        foreach (var rule in current.Rules.Where(r => r.Enabled))
        {
            var result = AlertRuleEvaluator.Evaluate(rule, metrics, rates, lags, brokerReachable);
            if (!result.Triggered)
                continue;

            var lastFired = current.Events.Concat(_unsaved)
                .Where(e => e.RuleId == rule.Id)
                .OrderByDescending(e => e.FiredAt)
                .FirstOrDefault();
            if (lastFired is not null && (now - lastFired.FiredAt).TotalMinutes < rule.CooldownMinutes)
                continue;

            fired.Add((new AlertEvent
            {
                RuleId = rule.Id,
                RuleName = rule.Name,
                Type = rule.Type,
                Severity = rule.Severity,
                Message = result.Message,
                CurrentValue = result.CurrentValue,
                Threshold = rule.Threshold,
                FiredAt = now,
            }, [.. rule.NotificationChannels]));
        }

        List<AlertEvent> unsaved = [.. _unsaved, .. fired.Select(f => f.Alert)];
        if (unsaved.Count > 0)
        {
            var update = _state.Update(state =>
            {
                state.Events.AddRange(unsaved);
                TrimHistory(state);
                return true;
            });
            _unsaved = update.Stored || !_state.IsShared ? [] : [.. unsaved.TakeLast(MaxHistoryEntries)];
        }

        foreach (var (alert, channelIds) in fired)
        {
            _logger?.LogWarning("Alert fired: [{Severity}] {Rule} — {Message}",
                alert.Severity, alert.RuleName, alert.Message);

            // Rules without explicit channel selection notify all enabled channels.
            var targets = channelIds.Count == 0
                ? channels
                : channels.Where(c => channelIds.Contains(c.Id)).ToList();
            await _dispatcher.DispatchAsync(alert, targets, cancellationToken);
        }

        // Raised every cycle (not only when an alert fires) so subscribers can
        // reflect the fresh LastEvaluatedAt and any newly persisted events.
        Changed?.Invoke();
    }

    /// <inheritdoc/>
    public Task<bool> SendTestAsync(NotificationChannel channel, CancellationToken cancellationToken = default)
        => _dispatcher.SendTestAsync(channel, cancellationToken);

    private static void TrimHistory(AlertingStateDocument state)
    {
        var excess = state.Events.Count - MaxHistoryEntries;
        if (excess <= 0)
            return;

        foreach (var oldest in state.Events.OrderBy(e => e.FiredAt).Take(excess).ToList())
            state.Events.Remove(oldest);
    }

    // What was edited, over what is stored: an entry that the editor neither had nor made is somebody else's, and so is
    // the newer version of one that the editor did not touch.
    private static List<T> Merge<T>(List<T> stored, List<T> edited, IEnumerable<T>? loaded, Func<T, string> id)
    {
        if (loaded is null)
            return edited;

        var had = loaded.DistinctBy(id).ToDictionary(id, entry => JsonSerializer.Serialize(entry));
        var now = stored.DistinctBy(id).ToDictionary(id);
        var merged = new List<T>();
        foreach (var entry in edited)
        {
            var untouched = had.GetValueOrDefault(id(entry)) == JsonSerializer.Serialize(entry);
            if (!untouched)
                merged.Add(entry);
            else if (now.TryGetValue(id(entry), out var newer))
                merged.Add(newer);
        }
        merged.AddRange(stored.Where(entry => !had.ContainsKey(id(entry)) && edited.All(e => id(e) != id(entry))));
        return merged;
    }

    private static T DeepClone<T>(T value)
        => JsonSerializer.Deserialize<T>(JsonSerializer.Serialize(value))!;
}
