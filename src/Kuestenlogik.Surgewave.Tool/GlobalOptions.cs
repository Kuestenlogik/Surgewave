using Kuestenlogik.Surgewave.Cli.Commands;
using System.CommandLine;

namespace Kuestenlogik.Surgewave.Cli;

/// <summary>
/// Global options available to all commands
/// </summary>
public static class GlobalOptions
{
    /// <summary>
    /// Bootstrap servers option (similar to kafka-topics.sh --bootstrap-server)
    /// Also supports --broker as a simpler alias for Surgewave users
    /// </summary>
    public static readonly Option<string> BootstrapServers = new("--bootstrap-server", "--broker", "-b")
    {
        Description = "The Surgewave broker to connect to",
        DefaultValueFactory = _ => "localhost:9092"
    };

    /// <summary>
    /// Verbose output option
    /// </summary>
    public static readonly Option<bool> Verbose = new("--verbose", "-v")
    {
        Description = "Show detailed output",
        DefaultValueFactory = _ => false
    };

    /// <summary>
    /// Output format option
    /// </summary>
    public static readonly Option<OutputFormat> Format = new("--format", "-f")
    {
        Description = "Output format (table, json, plain)",
        DefaultValueFactory = _ => OutputFormat.Table
    };

    /// <summary>
    /// Timeout option in milliseconds
    /// </summary>
    public static readonly Option<int> Timeout = new("--timeout", "-t")
    {
        Description = "How long to try for a connection to a broker, in milliseconds",
        DefaultValueFactory = _ => 30000
    };

    /// <summary>
    /// Skip confirmation prompts for destructive operations (delete, remove,
    /// decommission, restore). Equivalent to <c>--force</c> on individual
    /// destructive commands but available globally — set once for the whole
    /// CLI invocation. Mirrors the <c>--yes</c> flag from kubectl / gh / aws.
    /// </summary>
    public static readonly Option<bool> AssumeYes = new("--yes", "-y")
    {
        Description = "Skip confirmation prompts for destructive operations",
        DefaultValueFactory = _ => false,
    };

    /// <summary>
    /// Broker REST endpoint for plugin-management ops (repositories, signer
    /// trust store, plugin upload). Distinct from <see cref="BootstrapServers"/>
    /// because the Kafka-protocol port (9092) and the REST/gRPC port (9093)
    /// are different listeners. Falls back to <c>SURGEWAVE_BROKER_URL</c> if
    /// the flag isn't set and the env var is, otherwise is port 9093 of this
    /// machine, over TLS where it serves TLS.
    /// </summary>
    public static readonly Option<string> BrokerUrl = new("--broker-url")
    {
        Description = "Broker REST endpoint (overrides $SURGEWAVE_BROKER_URL)",
        DefaultValueFactory = _ =>
            Environment.GetEnvironmentVariable("SURGEWAVE_BROKER_URL")
            ?? BrokerAdminHttp.Endpoint("localhost").ToString().TrimEnd('/'),
    };
}

/// <summary>How a command prints its result.</summary>
public enum OutputFormat
{
    /// <summary>A table for people to read.</summary>
    Table,

    /// <summary>JSON for other programs to read.</summary>
    Json,

    /// <summary>Plain lines without decoration.</summary>
    Plain
}
