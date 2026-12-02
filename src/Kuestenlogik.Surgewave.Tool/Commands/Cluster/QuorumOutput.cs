using System.CommandLine;
using System.Globalization;
using System.Text.Json;

namespace Kuestenlogik.Surgewave.Cli.Commands.Cluster;

/// <summary>
/// How the cluster commands show the quorum of the metadata log and the answer to a change of its voters (#343).
/// </summary>
internal static class QuorumOutput
{
    // What a description of the quorum may take: it is one line of a status, not what the command is for.
    private static readonly TimeSpan DescribeTimeout = TimeSpan.FromSeconds(10);

    // How much longer than the change the request may take: the way to the broker and to the leader, and back.
    private static readonly TimeSpan ChangeHeadroom = TimeSpan.FromSeconds(30);

    /// <summary>The time a request for a change of <paramref name="timeoutMs"/> may take.</summary>
    public static TimeSpan HttpTimeout(int timeoutMs) => TimeSpan.FromMilliseconds(Math.Max(0, timeoutMs)) + ChangeHeadroom;

    /// <summary>
    /// The quorum from the broker's REST interface; where that is not reached, a quorum that says so, as the rest
    /// of a status is worth showing without it.
    /// </summary>
    public static async Task<QuorumView> DescribeAsync(ParseResult parseResult, CancellationToken ct)
    {
        try
        {
            using var http = QuorumClient.Create(parseResult, DescribeTimeout);
            return await QuorumClient.DescribeAsync(http, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ArgumentException or JsonException)
        {
            return QuorumView.Unavailable(
                $"{ex.Message} (the quorum is read from the broker's REST interface, see --broker-url)");
        }
    }

    public static object ToJson(QuorumView quorum) => quorum.Error is not null
        ? new { quorum.Error }
        : new
        {
            quorum.LeaderId,
            quorum.LeaderEpoch,
            quorum.HighWatermark,
            Voters = quorum.Voters.Select(ToJson),
            Observers = quorum.Observers.Select(ToJson),
        };

    public static void WritePlain(QuorumView quorum)
    {
        if (quorum.Error is not null)
        {
            ConsoleAccessor.Current.WriteLine($"quorum\tunavailable\t{quorum.Error}");
            return;
        }

        ConsoleAccessor.Current.WriteLine($"quorum\tleader={quorum.LeaderId}\tepoch={quorum.LeaderEpoch}\thigh-watermark={quorum.HighWatermark}");
        foreach (var voter in quorum.Voters)
            ConsoleAccessor.Current.WriteLine($"voter\t{voter.NodeId}\t{voter.LogEndOffset}\t{Lag(quorum, voter)}\t{voter.DirectoryId}");
        foreach (var observer in quorum.Observers)
            ConsoleAccessor.Current.WriteLine($"observer\t{observer.NodeId}\t{observer.LogEndOffset}\t{Lag(quorum, observer)}");
    }

    /// <summary>The voters and the observers in a line each, for a status that shows more than the quorum.</summary>
    public static (string Voters, string Observers) Summary(QuorumView quorum)
    {
        if (quorum.Error is not null)
            return ($"[yellow]not available[/] [dim]({Markup.Escape(quorum.Error)})[/]", "[dim]-[/]");

        var voters = string.Join(", ", quorum.Voters.Select(v =>
            v.NodeId == quorum.LeaderId ? $"[green bold]{v.NodeId}[/] (leader)" : v.NodeId.ToString(CultureInfo.InvariantCulture)));
        var observers = quorum.Observers.Count == 0
            ? "[dim]none[/]"
            : string.Join(", ", quorum.Observers.Select(o => o.NodeId.ToString(CultureInfo.InvariantCulture)));
        return (voters, observers);
    }

    public static void WriteTable(QuorumView quorum)
    {
        AnsiConsole.Write(new Rule("[bold]Quorum of the metadata log[/]").LeftJustified());
        AnsiConsole.WriteLine();

        if (quorum.Error is not null)
        {
            AnsiConsole.MarkupLine($"[yellow]Not available:[/] {Markup.Escape(quorum.Error)}");
            return;
        }

        AnsiConsole.MarkupLine(
            $"[bold]Leader:[/] {quorum.LeaderId}  [bold]Epoch:[/] {quorum.LeaderEpoch}  [bold]High watermark:[/] {quorum.HighWatermark}");
        AnsiConsole.WriteLine();

        var table = new Table();
        table.AddColumn("Node");
        table.AddColumn("Role");
        table.AddColumn("Log end");
        table.AddColumn("Lag");
        table.AddColumn("Last caught up");
        table.AddColumn("Directory id");

        foreach (var voter in quorum.Voters)
            table.AddRow(Row(quorum, voter, voter.NodeId == quorum.LeaderId ? "[green bold]Leader[/]" : "Voter"));
        foreach (var observer in quorum.Observers)
            table.AddRow(Row(quorum, observer, "[dim]Observer[/]"));

        AnsiConsole.Write(table);
    }

    /// <summary>Says how a change ended and gives the command's exit code.</summary>
    public static int WriteChange(OutputFormat format, string done, int nodeId, VoterChangeView result)
    {
        if (format == OutputFormat.Json)
        {
            ConsoleAccessor.Current.WriteLine(JsonSerializer.Serialize(
                new { NodeId = nodeId, Done = result.IsDone, result.ErrorCode, result.ErrorMessage, result.LeaderId, result.LeaderEpoch },
                ClusterJsonOptions.Indented));
        }
        else if (result.IsDone && format == OutputFormat.Plain)
        {
            ConsoleAccessor.Current.WriteLine($"{done}\t{nodeId}\tleader={result.LeaderId}\tepoch={result.LeaderEpoch}");
        }
        else if (result.IsDone)
        {
            ConsoleAccessor.Current.WriteSuccess($"Broker {nodeId} {done}: the new voter set is in the metadata log.");
        }
        else
        {
            ConsoleAccessor.Current.WriteError($"Broker {nodeId} not {done}: {result.ErrorCode} {result.ErrorMessage}".TrimEnd());
        }

        return result.IsDone ? 0 : 1;
    }

    private static object ToJson(QuorumReplicaView replica) => new
    {
        replica.NodeId,
        replica.DirectoryId,
        replica.LogEndOffset,
        replica.LastFetchTimestamp,
        replica.LastCaughtUpTimestamp,
        replica.Listeners,
    };

    private static string[] Row(QuorumView quorum, QuorumReplicaView replica, string role) =>
    [
        replica.NodeId.ToString(CultureInfo.InvariantCulture),
        role,
        replica.LogEndOffset < 0 ? "[dim]not heard[/]" : replica.LogEndOffset.ToString(CultureInfo.InvariantCulture),
        Lag(quorum, replica),
        replica.LastCaughtUpTimestamp < 0
            ? "[dim]-[/]"
            : DateTimeOffset.FromUnixTimeMilliseconds(replica.LastCaughtUpTimestamp).ToString("u", CultureInfo.InvariantCulture),
        replica.DirectoryId,
    ];

    // How far the node is behind the leader's log end; nothing where the leader has not heard from it.
    private static string Lag(QuorumView quorum, QuorumReplicaView replica)
    {
        var leaderEnd = quorum.Voters.FirstOrDefault(v => v.NodeId == quorum.LeaderId)?.LogEndOffset ?? -1;
        return replica.LogEndOffset < 0 || leaderEnd < 0
            ? "-"
            : Math.Max(0, leaderEnd - replica.LogEndOffset).ToString(CultureInfo.InvariantCulture);
    }
}
