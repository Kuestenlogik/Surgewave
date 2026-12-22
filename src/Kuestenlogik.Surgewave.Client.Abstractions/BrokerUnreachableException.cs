using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// No broker of the bootstrap list could be connected to within the limit for it, and the client has stopped trying.
/// The last failure is the <see cref="Exception.InnerException"/>.
/// </summary>
public sealed class BrokerUnreachableException : BrokerConnectionException
{
    /// <summary>The brokers that were tried.</summary>
    public IReadOnlyList<BrokerAddress> Brokers { get; } = [];

    /// <summary>How often each of them was tried.</summary>
    public int Attempts { get; }

    /// <summary>How long the client tried.</summary>
    public TimeSpan Elapsed { get; }

    /// <summary>Whether something took a connection but did not speak the native protocol, as a Kafka broker does not.</summary>
    internal bool SomethingAnswered { get; init; }

    /// <summary>Initializes a new instance of <see cref="BrokerUnreachableException"/>.</summary>
    public BrokerUnreachableException() { }

    /// <summary>Initializes a new instance of <see cref="BrokerUnreachableException"/> with a message.</summary>
    /// <param name="message">The error message.</param>
    public BrokerUnreachableException(string message) : base(message) { }

    /// <summary>Initializes a new instance of <see cref="BrokerUnreachableException"/> with a message and inner exception.</summary>
    /// <param name="message">The error message.</param>
    /// <param name="innerException">The inner exception.</param>
    public BrokerUnreachableException(string message, Exception innerException) : base(message, innerException) { }

    internal BrokerUnreachableException(IReadOnlyList<BrokerAddress> brokers, int attempts, TimeSpan elapsed, Exception? lastFailure)
        : base(
            $"Could not connect to {string.Join(", ", brokers)}: gave up after {attempts} attempt(s) in {elapsed.TotalSeconds:F1} s. " +
            $"Last failure: {lastFailure?.Message ?? "no answer"}",
            brokers[0].Host, brokers[0].Port, lastFailure)
    {
        Brokers = brokers;
        Attempts = attempts;
        Elapsed = elapsed;
    }
}
