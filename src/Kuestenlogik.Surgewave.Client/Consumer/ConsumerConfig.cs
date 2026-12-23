using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Client.Dlq;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Client.Consumer;

/// <summary>
/// Consumer configuration
/// </summary>
public sealed record ConsumerConfig : IValidatableConfig
{
    /// <summary>The brokers to connect to first, as <c>host:port</c>, separated by commas.</summary>
    [Required]
    [MinLength(1)]
    public required string BootstrapServers { get; init; }

    /// <summary>The consumer group to join, or <c>null</c> to read without one.</summary>
    public string? GroupId { get; init; }

    /// <summary>The name the client goes by in the logs, metrics and quotas of the broker.</summary>
    public string? ClientId { get; init; }

    /// <summary>Whether the offsets of consumed records are committed on their own.</summary>
    public bool EnableAutoCommit { get; init; } = true;

    /// <summary>How often offsets are committed on their own, in milliseconds.</summary>
    [Range(1, int.MaxValue)]
    public int AutoCommitIntervalMs { get; init; } = 5000;

    /// <summary>How many bytes the broker gathers before it answers a fetch.</summary>
    [Range(1, int.MaxValue)]
    public int FetchMinBytes { get; init; } = 1;

    /// <summary>How long the broker waits for those bytes, in milliseconds.</summary>
    [Range(0, int.MaxValue)]
    public int FetchMaxWaitMs { get; init; } = 500;

    /// <summary>The most records one poll gives back.</summary>
    [Range(1, 100_000)]
    public int MaxPollRecords { get; init; } = 500;

    /// <summary>
    /// Where to begin without a committed offset: <c>earliest</c>, <c>latest</c>, or <c>none</c> to fail.
    /// </summary>
    [RegularExpression("^(earliest|latest|none)$",
        ErrorMessage = "AutoOffsetReset must be 'earliest', 'latest' or 'none'.")]
    public string AutoOffsetReset { get; init; } = "latest"; // earliest, latest

    /// <summary>
    /// Dead Letter Queue configuration. Set to enable DLQ routing for handler failures.
    /// </summary>
    public ConsumerDlqConfig? DlqConfig { get; init; }

    /// <summary>
    /// Optional TLS client-cert configuration. When set, the consumer
    /// wraps its <see cref="System.Net.Sockets.NetworkStream"/> with
    /// <see cref="System.Net.Security.SslStream"/> and presents the
    /// PEM-encoded cert during the handshake.
    /// </summary>
    public SslOptions? Ssl { get; init; }

    /// <summary>
    /// Optional SASL credentials. When set, the consumer runs the
    /// Kafka SASL handshake immediately after the TCP/TLS connect,
    /// before the first fetch frame.
    /// </summary>
    public SaslOptions? Sasl { get; init; }

    /// <inheritdoc />
    public IReadOnlyList<string> Validate() => ConfigValidator.ValidateDataAnnotations(this);
}
