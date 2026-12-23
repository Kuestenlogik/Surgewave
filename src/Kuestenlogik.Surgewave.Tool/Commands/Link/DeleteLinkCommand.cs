using System.CommandLine;
using System.CommandLine.Parsing;

namespace Kuestenlogik.Surgewave.Cli.Commands.Link;

/// <summary>
/// Delete a cluster link (surgewave link delete)
/// </summary>
public class DeleteLinkCommand : CommandBase
{
    private readonly Option<string> _linkIdOption = new("--link-id", "-l") { Description = "Link ID to delete", Required = true };
    private readonly Option<bool> _yesOption = new("--yes", "-y") { Description = "Skip confirmation prompt" };

    /// <summary>Creates the <c>delete</c> command.</summary>
    public DeleteLinkCommand() : base("delete", "Delete a cluster link")
    {
        Options.Add(_linkIdOption);
        Options.Add(_yesOption);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var linkId = parseResult.GetValue(_linkIdOption)!;
        var localYes = parseResult.GetValue(_yesOption);

        if (!ConfirmDestructive(parseResult, $"Delete cluster link '{linkId}'? This will stop all mirror topics.", localYes))
        {
            WriteWarning("Delete cancelled.");
            return 0;
        }

        try
        {
            using var http = LinkApi.Open(parseResult, TimeSpan.FromSeconds(30));
            var response = await http.DeleteAsync($"/api/cluster-links/{Uri.EscapeDataString(linkId)}", ct);

            if (!response.IsSuccessStatusCode)
            {
                var body = await response.Content.ReadAsStringAsync(ct);
                WriteError($"Failed to delete cluster link '{linkId}': {response.StatusCode} — {LinkApi.ExtractErrorMessage(body)}");
                return 1;
            }

            WriteSuccess($"Cluster link '{linkId}' deleted.");
            return 0;
        }
        catch (Exception ex)
        {
            WriteError(ex);
            return 1;
        }
    }
}
