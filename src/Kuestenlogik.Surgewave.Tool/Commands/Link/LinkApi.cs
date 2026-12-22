using System.CommandLine;
using System.Text.Json;
using Spectre.Console;

namespace Kuestenlogik.Surgewave.Cli.Commands.Link;

/// <summary>
/// Shared helpers for cluster link commands talking to the broker REST API
/// (/api/cluster-links).
/// </summary>
internal static class LinkApi
{
    /// <summary>
    /// The broker's REST interface: at <c>--broker-url</c> or SURGEWAVE_BROKER_URL where one is given, at its default
    /// port of the bootstrap server's host otherwise.
    /// </summary>
    public static HttpClient Open(ParseResult parseResult, TimeSpan timeout)
    {
        if (parseResult.GetResult(GlobalOptions.BrokerUrl) is { Implicit: false }
            || Environment.GetEnvironmentVariable("SURGEWAVE_BROKER_URL") is { Length: > 0 })
        {
            return Cluster.QuorumClient.Create(parseResult, timeout);
        }

        var (host, _) = CommandBase.ParseBootstrapServer(CommandBase.GetBootstrapServers(parseResult));
        return BrokerAdminHttp.Create(BrokerAdminHttp.Endpoint(host), timeout);
    }

    /// <summary>
    /// Extracts a human-readable error message from an error response body
    /// ({"message": "..."} or {"error": "..."}), falling back to the raw body.
    /// </summary>
    public static string ExtractErrorMessage(string body)
    {
        if (string.IsNullOrWhiteSpace(body))
        {
            return "(no details)";
        }

        try
        {
            using var doc = JsonDocument.Parse(body);
            var root = doc.RootElement;
            if (root.ValueKind == JsonValueKind.Object)
            {
                if (root.TryGetProperty("message", out var message) && message.ValueKind == JsonValueKind.String)
                {
                    return message.GetString()!;
                }
                if (root.TryGetProperty("error", out var error) && error.ValueKind == JsonValueKind.String)
                {
                    return error.GetString()!;
                }
            }
        }
        catch (JsonException)
        {
            // Not JSON — return raw body below
        }

        return body;
    }

    public static string? GetString(JsonElement element, string name)
        => element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;

    public static long GetInt64(JsonElement element, string name)
        => element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number
            ? value.GetInt64()
            : 0;

    public static string StateColor(string? state) => state?.ToUpperInvariant() switch
    {
        "ACTIVE" => "green",
        "PAUSED" => "yellow",
        "ERROR" => "red",
        _ => "blue"
    };

    /// <summary>
    /// Renders a link status DTO ({linkId, state, remoteClusterId,
    /// mirroredTopicCount, totalLagMessages, lastFetchTimestamp, errorMessage}) as a property grid.
    /// </summary>
    public static void WriteStatusGrid(JsonElement status)
    {
        var state = GetString(status, "state") ?? "unknown";

        var grid = new Grid();
        grid.AddColumn();
        grid.AddColumn();
        grid.AddRow("[bold]Link ID:[/]", Markup.Escape(GetString(status, "linkId") ?? ""));
        grid.AddRow("[bold]State:[/]", $"[{StateColor(state)}]{Markup.Escape(state)}[/]");
        grid.AddRow("[bold]Remote Cluster:[/]", Markup.Escape(GetString(status, "remoteClusterId") ?? "unknown"));
        grid.AddRow("[bold]Mirrored Topics:[/]", GetInt64(status, "mirroredTopicCount").ToString());
        grid.AddRow("[bold]Total Lag:[/]", $"{GetInt64(status, "totalLagMessages")} messages");
        grid.AddRow("[bold]Last Fetch:[/]", Markup.Escape(GetString(status, "lastFetchTimestamp") ?? "never"));
        if (GetString(status, "errorMessage") is { } error)
            grid.AddRow("[bold]Error:[/]", $"[red]{Markup.Escape(error)}[/]");
        AnsiConsole.Write(grid);
    }

    /// <summary>What a mirror topic lacks of its source, or what is not known of it.</summary>
    public static string LagOf(JsonElement mirror)
        => mirror.TryGetProperty("lagMessages", out var lag) && lag.ValueKind == JsonValueKind.Number ? lag.GetInt64().ToString(System.Globalization.CultureInfo.InvariantCulture) : "unknown";

    /// <summary>What holds the partitions of a mirror topic up, one line each.</summary>
    public static IEnumerable<string> ProblemsOf(JsonElement mirror)
        => mirror.GetProperty("partitions").EnumerateArray()
            .Where(p => GetString(p, "problem") is not null)
            .Select(p => $"{GetInt64(p, "partition")}: {GetString(p, "problem")}");
}
