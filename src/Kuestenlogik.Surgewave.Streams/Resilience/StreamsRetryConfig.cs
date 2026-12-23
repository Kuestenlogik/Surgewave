namespace Kuestenlogik.Surgewave.Streams.Resilience;

/// <summary>
/// Configuration for retry behavior in streams processing.
/// </summary>
public sealed class StreamsRetryConfig
{
    /// <summary>Whether a record that fails is tried again.</summary>
    public bool Enabled { get; init; }

    /// <summary>How often it is tried again.</summary>
    public int MaxRetries { get; init; } = 3;

    /// <summary>Time before the first try.</summary>
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>Longest time between two tries.</summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>How the time between two tries grows.</summary>
    public BackoffStrategy BackoffStrategy { get; init; } = BackoffStrategy.ExponentialWithJitter;

    /// <summary>Decides whether an exception is worth another try; null for all.</summary>
    public Func<Exception, bool>? ShouldRetry { get; init; }

    // ── Circuit-breaker settings ──────────────────────────────────────────
    /// <summary>Activates the circuit breaker (default: false).</summary>
    public bool EnableCircuitBreaker { get; init; }

    /// <summary>Number of consecutive failures that trip the circuit breaker (default: 5).</summary>
    public int CircuitBreakerThreshold { get; init; } = 5;

    /// <summary>How long the breaker stays Open before probing recovery (default: 30 s).</summary>
    public TimeSpan CircuitBreakerResetTimeout { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>
/// Backoff strategy for retry delays.
/// </summary>
public enum BackoffStrategy
{
    /// <summary>It stays the same.</summary>
    Fixed,

    /// <summary>It doubles.</summary>
    Exponential,

    /// <summary>It doubles, with a random part so that not all try at once.</summary>
    ExponentialWithJitter,

    /// <summary>It grows by the same amount.</summary>
    Linear
}
