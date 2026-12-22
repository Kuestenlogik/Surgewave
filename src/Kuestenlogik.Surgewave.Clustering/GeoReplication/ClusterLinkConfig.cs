using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Clustering.GeoReplication;

/// <summary>
/// Configuration for a single cluster link used in geo-replication.
/// </summary>
public sealed class ClusterLinkConfig : IValidatableConfig
{
    /// <summary>
    /// Unique identifier for this cluster link.
    /// </summary>
    [Required]
    [MinLength(1)]
    public string LinkId { get; set; } = "";

    /// <summary>
    /// Bootstrap servers of the remote cluster (comma-separated host:port pairs). Any one of them leads to the others.
    /// </summary>
    [Required]
    [MinLength(1)]
    public string RemoteBootstrapServers { get; set; } = "";

    /// <summary>
    /// Identifier of the remote cluster (optional, for display/logging).
    /// </summary>
    public string? RemoteClusterId { get; set; }

    /// <summary>
    /// Regex pattern to filter topics for replication. Only matching topics are mirrored.
    /// </summary>
    [Required]
    [MinLength(1)]
    public string TopicFilter { get; set; } = ".*";

    /// <summary>
    /// Topics to explicitly exclude from replication (blacklist).
    /// </summary>
    public string[] TopicExcludes { get; set; } = [];

    /// <summary>
    /// How long, in milliseconds, a fetch waits at the remote cluster where it finds no new records.
    /// </summary>
    [Range(1, int.MaxValue)]
    public int FetchIntervalMs { get; set; } = 500;

    /// <summary>
    /// Maximum bytes to fetch per request from the remote cluster.
    /// </summary>
    [Range(1024, int.MaxValue)]
    public int FetchMaxBytes { get; set; } = 1024 * 1024;

    /// <summary>
    /// The number of connections the link fetches over from each broker of the remote cluster; every one of them serves
    /// a share of the partitions.
    /// </summary>
    [Range(1, 1024)]
    public int FetcherThreads { get; set; } = 4;

    /// <summary>
    /// Interval in milliseconds for metadata synchronization (topic discovery).
    /// </summary>
    [Range(100, int.MaxValue)]
    public int MetadataSyncIntervalMs { get; set; } = 30_000;

    /// <summary>
    /// Interval in milliseconds for consumer offset synchronization.
    /// </summary>
    [Range(100, int.MaxValue)]
    public int ConsumerOffsetSyncIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// Whether to synchronize consumer group offsets from the remote cluster. A group that has members here keeps its
    /// own.
    /// </summary>
    public bool SyncConsumerOffsets { get; set; } = true;

    /// <summary>
    /// Whether to synchronize topic configurations from the remote cluster.
    /// </summary>
    public bool SyncTopicConfigs { get; set; } = true;

    /// <summary>
    /// Whether to take over the ACLs of the remote cluster. One that is removed there is removed here too.
    /// </summary>
    public bool SyncAcls { get; set; } = false;

    /// <summary>
    /// Regex pattern of the consumer groups whose offsets are synchronized.
    /// </summary>
    [Required]
    [MinLength(1)]
    public string ConsumerGroupFilter { get; set; } = ".*";

    /// <summary>
    /// What the names of the mirror topics begin with before the name of the topic they mirror. With it, two clusters
    /// can mirror a topic of the same name from each other.
    /// </summary>
    public string TopicPrefix { get; set; } = "";

    /// <summary>
    /// How the remote cluster is spoken to, in Kafka's words: <c>PLAINTEXT</c>, <c>SSL</c>, <c>SASL_PLAINTEXT</c> or
    /// <c>SASL_SSL</c>.
    /// </summary>
    public string SecurityProtocol { get; set; } = "PLAINTEXT";

    /// <summary>How the link signs in: <c>PLAIN</c>, <c>SCRAM-SHA-256</c> or <c>SCRAM-SHA-512</c>.</summary>
    public string SaslMechanism { get; set; } = PlainMechanism;

    /// <summary>The name the link signs in with.</summary>
    public string? SaslUsername { get; set; }

    /// <summary>The password the link signs in with.</summary>
    [JsonIgnore]
    public string? SaslPassword { get; set; }

    /// <summary>A PEM file with the authorities to trust; the ones the machine trusts where there is none.</summary>
    public string? SslCaLocation { get; set; }

    /// <summary>A PEM file with the certificate the link shows, for a remote cluster that asks for one.</summary>
    public string? SslCertificateLocation { get; set; }

    /// <summary>A PEM file with the key of <see cref="SslCertificateLocation"/>, where that file does not have it.</summary>
    public string? SslKeyLocation { get; set; }

    /// <summary>The password of the key.</summary>
    [JsonIgnore]
    public string? SslKeyPassword { get; set; }

    internal const string PlainMechanism = "PLAIN";

    internal bool UsesTls => SecurityProtocol.EndsWith("SSL", StringComparison.OrdinalIgnoreCase);

    internal bool UsesSasl => SecurityProtocol.StartsWith("SASL_", StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc />
    public IReadOnlyList<string> Validate()
    {
        var errors = new List<string>(ConfigValidator.ValidateDataAnnotations(this));

        if (TopicExcludes.Any(string.IsNullOrWhiteSpace))
            errors.Add($"{nameof(TopicExcludes)}: must not contain empty entries.");

        if (TopicPrefix.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('.' or '_' or '-')))
            errors.Add($"{nameof(TopicPrefix)}: only letters, digits, '.', '_' and '-' are allowed in the name of a topic.");

        if (SecurityProtocol.ToUpperInvariant() is not ("PLAINTEXT" or "SSL" or "SASL_PLAINTEXT" or "SASL_SSL"))
            errors.Add($"{nameof(SecurityProtocol)}: must be PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL.");
        else if (UsesSasl)
        {
            if (SaslMechanism.ToUpperInvariant() is not (PlainMechanism or "SCRAM-SHA-256" or "SCRAM-SHA-512"))
                errors.Add($"{nameof(SaslMechanism)}: must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512.");
            if (string.IsNullOrEmpty(SaslUsername) || string.IsNullOrEmpty(SaslPassword))
                errors.Add($"{nameof(SaslUsername)}, {nameof(SaslPassword)}: both are needed for {SecurityProtocol}.");
        }

        foreach (var (name, pattern) in new[] { (nameof(TopicFilter), TopicFilter), (nameof(ConsumerGroupFilter), ConsumerGroupFilter) })
        {
            try
            {
                _ = TopicFilterPattern.Compile(pattern);
            }
            catch (ArgumentException ex)
            {
                errors.Add($"{name}: {ex.Message}");
            }
        }

        return errors;
    }
}
