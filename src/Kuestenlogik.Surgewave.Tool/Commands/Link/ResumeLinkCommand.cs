using System.CommandLine;
using System.CommandLine.Parsing;

namespace Kuestenlogik.Surgewave.Cli.Commands.Link;

/// <summary>
/// Resume a paused cluster link (surgewave link resume)
/// </summary>
public class ResumeLinkCommand : CommandBase
{
    private readonly Option<string> _linkIdOption = new("--link-id", "-l") { Description = "Link ID to resume", Required = true };

    /// <summary>Creates the <c>resume</c> command.</summary>
    public ResumeLinkCommand() : base("resume", "Resume a paused cluster link")
    {
        Options.Add(_linkIdOption);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var linkId = parseResult.GetValue(_linkIdOption)!;

        try
        {
            using var http = LinkApi.Open(parseResult, TimeSpan.FromSeconds(30));
            var response = await http.PostAsync($"/api/cluster-links/{Uri.EscapeDataString(linkId)}/resume", null, ct);

            if (!response.IsSuccessStatusCode)
            {
                var body = await response.Content.ReadAsStringAsync(ct);
                WriteError($"Failed to resume cluster link '{linkId}': {response.StatusCode} — {LinkApi.ExtractErrorMessage(body)}");
                return 1;
            }

            WriteSuccess($"Cluster link '{linkId}' resumed.");
            return 0;
        }
        catch (Exception ex)
        {
            WriteError(ex);
            return 1;
        }
    }
}
