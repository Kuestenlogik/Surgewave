using System.CommandLine;
using System.CommandLine.Parsing;
using System.Text.Json;
using Spectre.Console;

namespace Kuestenlogik.Surgewave.Cli.Commands.Link;

/// <summary>
/// Describe a cluster link (surgewave link describe)
/// </summary>
public class DescribeLinkCommand : CommandBase
{
    private readonly Option<string> _linkIdOption = new("--link-id", "-l") { Description = "Link ID to describe", Required = true };

    /// <summary>Creates the <c>describe</c> command.</summary>
    public DescribeLinkCommand() : base("describe", "Show details of a cluster link")
    {
        Aliases.Add("show");
        Options.Add(_linkIdOption);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var linkId = parseResult.GetValue(_linkIdOption)!;
        var format = GetFormat(parseResult);

        try
        {
            using var http = LinkApi.Open(parseResult, TimeSpan.FromSeconds(30));
            var response = await http.GetAsync($"/api/cluster-links/{Uri.EscapeDataString(linkId)}", ct);
            var json = await response.Content.ReadAsStringAsync(ct);

            if (!response.IsSuccessStatusCode)
            {
                WriteError($"Failed to describe cluster link '{linkId}': {response.StatusCode} — {LinkApi.ExtractErrorMessage(json)}");
                return 1;
            }

            // The mirrors with it: they are why anybody looks at a link.
            var answer = await http.GetAsync($"/api/cluster-links/{Uri.EscapeDataString(linkId)}/mirror-topics", ct);
            var mirrorsJson = await answer.Content.ReadAsStringAsync(ct);
            if (!answer.IsSuccessStatusCode)
            {
                WriteError($"Failed to list the mirror topics of '{linkId}': {answer.StatusCode} — {LinkApi.ExtractErrorMessage(mirrorsJson)}");
                return 1;
            }
            using var mirrorsDoc = JsonDocument.Parse(mirrorsJson);
            var mirrors = mirrorsDoc.RootElement.GetProperty("mirrorTopics");

            if (format == OutputFormat.Json)
            {
                using var doc = JsonDocument.Parse(json);
                Console.WriteLine(JsonSerializer.Serialize(new { link = doc.RootElement, mirrorTopics = mirrors }, JsonOptions.Indented));
            }
            else if (format == OutputFormat.Plain)
            {
                using var doc = JsonDocument.Parse(json);
                var status = doc.RootElement;
                Console.WriteLine(
                    $"{LinkApi.GetString(status, "linkId")}\t{LinkApi.GetString(status, "state")}\t" +
                    $"{LinkApi.GetString(status, "remoteClusterId")}\t{LinkApi.GetInt64(status, "mirroredTopicCount")}\t" +
                    $"{LinkApi.GetInt64(status, "totalLagMessages")}\t{LinkApi.GetString(status, "lastFetchTimestamp")}");
                foreach (var mirror in mirrors.EnumerateArray())
                {
                    Console.WriteLine(
                        $"{LinkApi.GetString(mirror, "topic")}\t{LinkApi.GetString(mirror, "sourceTopic")}\t" +
                        $"{mirror.GetProperty("partitions").GetArrayLength()}\t{LinkApi.LagOf(mirror)}\t{string.Join("; ", LinkApi.ProblemsOf(mirror))}");
                }
            }
            else
            {
                using var doc = JsonDocument.Parse(json);
                LinkApi.WriteStatusGrid(doc.RootElement);
                if (mirrors.GetArrayLength() > 0)
                {
                    var table = new Table();
                    table.AddColumns("Mirror Topic", "Source Topic", "Partitions", "Lag", "Problem");
                    foreach (var mirror in mirrors.EnumerateArray())
                    {
                        table.AddRow(
                            Markup.Escape(LinkApi.GetString(mirror, "topic") ?? ""),
                            Markup.Escape(LinkApi.GetString(mirror, "sourceTopic") ?? ""),
                            mirror.GetProperty("partitions").GetArrayLength().ToString(),
                            LinkApi.LagOf(mirror),
                            Markup.Escape(string.Join("\n", LinkApi.ProblemsOf(mirror))));
                    }
                    AnsiConsole.Write(table);
                }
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
