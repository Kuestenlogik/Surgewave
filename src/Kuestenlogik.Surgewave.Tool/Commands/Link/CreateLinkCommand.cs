using System.CommandLine;
using System.CommandLine.Parsing;
using System.Net.Http.Json;
using System.Text.Json;

namespace Kuestenlogik.Surgewave.Cli.Commands.Link;

/// <summary>
/// Create a cluster link for geo-replication (surgewave link create)
/// </summary>
public class CreateLinkCommand : CommandBase
{
    private readonly Option<string> _linkIdOption = new("--link-id", "-l") { Description = "Unique identifier for this cluster link", Required = true };
    private readonly Option<string> _remoteOption = new("--remote", "-r") { Description = "Remote bootstrap servers (host:port,...)", Required = true };
    private readonly Option<string?> _topicFilterOption = new("--topic-filter") { Description = "Regex filter for topics to replicate (default: all topics)" };
    private readonly Option<bool> _syncOffsetsOption = new("--sync-offsets") { Description = "Sync consumer group offsets", DefaultValueFactory = _ => true };
    private readonly Option<bool> _syncConfigsOption = new("--sync-configs") { Description = "Sync topic configurations", DefaultValueFactory = _ => true };

    private readonly Option<bool> _syncAclsOption = new("--sync-acls") { Description = "Sync the remote cluster's ACLs into this one" };
    private readonly Option<string[]> _excludesOption = new("--exclude") { Description = "Topic not to replicate (repeatable)", AllowMultipleArgumentsPerToken = true };
    private readonly Option<string?> _prefixOption = new("--topic-prefix") { Description = "Prefix of the mirror topics' names, for clusters that mirror each other" };
    private readonly Option<string?> _groupFilterOption = new("--group-filter") { Description = "Regex filter for the consumer groups whose offsets are synced (default: all)" };
    private readonly Option<string?> _securityProtocolOption = new("--security-protocol") { Description = "PLAINTEXT or SSL. A link that signs in is configured at the brokers (Surgewave:ClusterLinks)" };
    private readonly Option<string?> _caOption = new("--ssl-ca-location") { Description = "PEM file, at the brokers, of the CA that signed the remote brokers' certificates" };

    /// <summary>Creates the <c>create</c> command.</summary>
    public CreateLinkCommand() : base("create", "Create a new cluster link")
    {
        Options.Add(_linkIdOption);
        Options.Add(_remoteOption);
        Options.Add(_topicFilterOption);
        Options.Add(_syncOffsetsOption);
        Options.Add(_syncConfigsOption);
        Options.Add(_syncAclsOption);
        Options.Add(_excludesOption);
        Options.Add(_prefixOption);
        Options.Add(_groupFilterOption);
        Options.Add(_securityProtocolOption);
        Options.Add(_caOption);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var linkId = parseResult.GetValue(_linkIdOption)!;
        var remote = parseResult.GetValue(_remoteOption)!;
        var topicFilter = parseResult.GetValue(_topicFilterOption);
        var syncOffsets = parseResult.GetValue(_syncOffsetsOption);
        var syncConfigs = parseResult.GetValue(_syncConfigsOption);
        var format = GetFormat(parseResult);

        WriteVerbose(parseResult, $"Creating cluster link '{linkId}' to {remote}...");

        try
        {
            using var http = LinkApi.Open(parseResult, TimeSpan.FromSeconds(30));

            var request = new
            {
                linkId,
                remoteBootstrapServers = remote,
                topicFilter,
                syncConsumerOffsets = syncOffsets,
                syncTopicConfigs = syncConfigs,
                syncAcls = parseResult.GetValue(_syncAclsOption),
                topicExcludes = parseResult.GetValue(_excludesOption) ?? [],
                topicPrefix = parseResult.GetValue(_prefixOption),
                consumerGroupFilter = parseResult.GetValue(_groupFilterOption),
                securityProtocol = parseResult.GetValue(_securityProtocolOption),
                sslCaLocation = parseResult.GetValue(_caOption),
            };

            var response = await http.PostAsJsonAsync("/api/cluster-links", request, ct);
            var json = await response.Content.ReadAsStringAsync(ct);

            if (!response.IsSuccessStatusCode)
            {
                WriteError($"Failed to create cluster link: {response.StatusCode} — {LinkApi.ExtractErrorMessage(json)}");
                return 1;
            }

            if (format == OutputFormat.Json)
            {
                Console.WriteLine(json);
            }
            else if (format == OutputFormat.Plain)
            {
                Console.WriteLine($"created {linkId} remote={remote}");
            }
            else
            {
                using var doc = JsonDocument.Parse(json);
                LinkApi.WriteStatusGrid(doc.RootElement);
                WriteSuccess($"Cluster link '{linkId}' created.");
            }

            return 0;
        }
        catch (Exception ex)
        {
            WriteError(ex);
            return 1;
        }
    }
}
