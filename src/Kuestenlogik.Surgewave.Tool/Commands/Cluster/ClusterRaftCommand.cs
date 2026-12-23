using System.CommandLine;
using System.CommandLine.Parsing;
using System.Globalization;
using System.Text.Json;
using Kuestenlogik.Surgewave.Client.Native;
using Spectre.Console;

namespace Kuestenlogik.Surgewave.Cli.Commands.Cluster;

/// <summary>
/// Cluster Raft command (surgewave cluster raft): the Raft state of the broker asked and the quorum of the metadata
/// log as its leader knows it, and with <c>add-voter</c> and <c>remove-voter</c> the changes of its voters (#343).
/// </summary>
public sealed class ClusterRaftCommand : CommandBase
{
    /// <summary>Creates the <c>raft</c> command.</summary>
    public ClusterRaftCommand() : base("raft", "Show Raft consensus state and change the voters of the metadata log")
    {
        Subcommands.Add(new ClusterRaftAddVoterCommand());
        Subcommands.Add(new ClusterRaftRemoveVoterCommand());
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var format = GetFormat(parseResult);

        try
        {
            await using var client = CreateClient(parseResult);
            await client.ConnectAsync(ct);

            var clusterInfo = await client.Cluster.GetClusterInfoAsync(ct);
            var quorum = await QuorumOutput.DescribeAsync(parseResult, ct);

            if (format == OutputFormat.Json)
            {
                var raftState = new
                {
                    ThisBroker = new
                    {
                        Id = clusterInfo.BrokerId,
                        IsLeader = clusterInfo.IsRaftLeader,
                        IsController = clusterInfo.IsController
                    },
                    Term = clusterInfo.RaftTerm,
                    Controller = new
                    {
                        Id = clusterInfo.ControllerId,
                        Epoch = clusterInfo.ControllerEpoch
                    },
                    Quorum = QuorumOutput.ToJson(quorum),
                };
                Console.WriteLine(JsonSerializer.Serialize(raftState, ClusterJsonOptions.Indented));
            }
            else if (format == OutputFormat.Plain)
            {
                Console.WriteLine($"term\t{clusterInfo.RaftTerm}");
                Console.WriteLine($"broker\t{clusterInfo.BrokerId}\t{(clusterInfo.IsRaftLeader ? "Leader" : "Follower")}");
                Console.WriteLine($"controller\t{clusterInfo.ControllerId}\tepoch={clusterInfo.ControllerEpoch}");
                QuorumOutput.WritePlain(quorum);
            }
            else
            {
                AnsiConsole.Write(new Rule("[bold blue]Raft Consensus State[/]").LeftJustified());
                AnsiConsole.WriteLine();

                var grid = new Grid();
                grid.AddColumn();
                grid.AddColumn();

                grid.AddRow("[bold]Current Term:[/]", clusterInfo.RaftTerm.ToString(CultureInfo.InvariantCulture));
                grid.AddRow("[bold]This Broker ID:[/]", clusterInfo.BrokerId.ToString(CultureInfo.InvariantCulture));
                grid.AddRow("[bold]Role:[/]", clusterInfo.IsRaftLeader ? "[green bold]LEADER[/]" : "[dim]Follower[/]");
                grid.AddRow("[bold]Controller ID:[/]", clusterInfo.ControllerId.ToString(CultureInfo.InvariantCulture));
                grid.AddRow("[bold]Controller Epoch:[/]", clusterInfo.ControllerEpoch.ToString(CultureInfo.InvariantCulture));

                AnsiConsole.Write(grid);
                AnsiConsole.WriteLine();

                QuorumOutput.WriteTable(quorum);
            }

            return 0;
        }
        catch (Exception ex)
        {
            WriteError($"Failed to get Raft state: {ex.Message}");
            return 1;
        }
    }
}

/// <summary>
/// surgewave cluster raft add-voter: adds a broker to the voters of the metadata log. The broker follows the log
/// already; it gets its vote once it holds all the leader has.
/// </summary>
public sealed class ClusterRaftAddVoterCommand : CommandBase
{
    private readonly Argument<int> _nodeArg = new("node-id") { Description = "The broker to add to the voters" };

    private readonly Option<string?> _endpointOpt = new("--endpoint")
    {
        Description = "The broker's replication endpoint as host:port (default: the one the cluster knows it by)",
    };

    private readonly Option<string?> _directoryOpt = new("--directory-id")
    {
        Description = "The broker's directory id, as a UUID",
    };

    private readonly Option<bool> _noWaitOpt = new("--no-wait")
    {
        Description = "Return once the leader has written the new voter set, without waiting for its commit",
    };

    /// <summary>Creates the <c>add-voter</c> command.</summary>
    public ClusterRaftAddVoterCommand() : base("add-voter", "Add a broker to the voters of the metadata log")
    {
        Arguments.Add(_nodeArg);
        Options.Add(_endpointOpt);
        Options.Add(_directoryOpt);
        Options.Add(_noWaitOpt);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var nodeId = parseResult.GetValue(_nodeArg);
        var timeoutMs = GetTimeout(parseResult);

        (string Host, int Port)? endpoint = null;
        if (parseResult.GetValue(_endpointOpt) is { Length: > 0 } named)
        {
            var separator = named.LastIndexOf(':');
            if (separator <= 0 || !int.TryParse(named.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var port))
            {
                WriteError($"'{named}' is no endpoint: host:port is expected.");
                return 1;
            }

            endpoint = (named[..separator], port);
        }

        try
        {
            using var http = QuorumClient.Create(parseResult, QuorumOutput.HttpTimeout(timeoutMs));
            var result = await QuorumClient.AddVoterAsync(
                http, nodeId, parseResult.GetValue(_directoryOpt), endpoint, timeoutMs, !parseResult.GetValue(_noWaitOpt), ct);
            return QuorumOutput.WriteChange(GetFormat(parseResult), "added", nodeId, result);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ArgumentException)
        {
            WriteError($"Failed to add voter {nodeId}: {ex.Message}");
            return 1;
        }
    }
}

/// <summary>
/// surgewave cluster raft remove-voter: removes a broker from the voters of the metadata log. It goes on following
/// the log; a leader that is removed steps down.
/// </summary>
public sealed class ClusterRaftRemoveVoterCommand : CommandBase
{
    private readonly Argument<int> _nodeArg = new("node-id") { Description = "The voter to remove" };

    private readonly Option<string?> _directoryOpt = new("--directory-id")
    {
        Description = "The voter's directory id, as a UUID: a voter with another one is not removed",
    };

    /// <summary>Creates the <c>remove-voter</c> command.</summary>
    public ClusterRaftRemoveVoterCommand() : base("remove-voter", "Remove a broker from the voters of the metadata log")
    {
        Arguments.Add(_nodeArg);
        Options.Add(_directoryOpt);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var nodeId = parseResult.GetValue(_nodeArg);
        var timeoutMs = GetTimeout(parseResult);

        if (!ConfirmDestructive(parseResult, $"Remove broker [bold]{nodeId}[/] from the voters of the metadata log?"))
            return 1;

        try
        {
            using var http = QuorumClient.Create(parseResult, QuorumOutput.HttpTimeout(timeoutMs));
            var result = await QuorumClient.RemoveVoterAsync(http, nodeId, parseResult.GetValue(_directoryOpt), timeoutMs, ct);
            return QuorumOutput.WriteChange(GetFormat(parseResult), "removed", nodeId, result);
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException or ArgumentException)
        {
            WriteError($"Failed to remove voter {nodeId}: {ex.Message}");
            return 1;
        }
    }
}
