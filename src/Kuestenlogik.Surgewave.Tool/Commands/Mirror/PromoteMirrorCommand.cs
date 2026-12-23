using System.CommandLine;
using System.CommandLine.Parsing;
using Kuestenlogik.Surgewave.Cli.Commands.Link;

namespace Kuestenlogik.Surgewave.Cli.Commands.Mirror;

/// <summary>
/// Promote a mirror topic to writable (planned migration) (surgewave mirror promote)
/// </summary>
public class PromoteMirrorCommand : CommandBase
{
    private readonly Argument<string> _topicArgument = new("topic") { Description = "Name of the mirror topic to promote" };
    private readonly Option<string> _linkOption = new("--link", "-l") { Description = "Cluster link ID the mirror topic belongs to", Required = true };

    private readonly Option<int> _waitOption = new("--wait") { Description = "Seconds to wait for the records still missing", DefaultValueFactory = _ => 30 };

    /// <summary>Creates the <c>promote</c> command.</summary>
    public PromoteMirrorCommand() : base("promote", "Promote a mirror topic to writable (planned migration)")
    {
        Arguments.Add(_topicArgument);
        Options.Add(_linkOption);
        Options.Add(_waitOption);
        this.SetAction(ExecuteAsync);
    }

    private async Task<int> ExecuteAsync(ParseResult parseResult, CancellationToken ct)
    {
        var topic = parseResult.GetValue(_topicArgument)!;
        var linkId = parseResult.GetValue(_linkOption)!;
        var format = GetFormat(parseResult);
        var wait = Math.Max(1, parseResult.GetValue(_waitOption));

        try
        {
            using var http = LinkApi.Open(parseResult, TimeSpan.FromSeconds(30 + (double)wait));
            var response = await http.PostAsync(
                $"/api/cluster-links/{Uri.EscapeDataString(linkId)}/mirror-topics/{Uri.EscapeDataString(topic)}/promote?timeoutSeconds={wait}",
                null,
                ct);
            var body = await response.Content.ReadAsStringAsync(ct);

            if (!response.IsSuccessStatusCode)
            {
                WriteError($"Failed to promote mirror topic '{topic}': {response.StatusCode} — {LinkApi.ExtractErrorMessage(body)}");
                return 1;
            }

            if (format == OutputFormat.Json)
            {
                Console.WriteLine(body);
            }
            else if (format == OutputFormat.Plain)
            {
                Console.WriteLine($"promoted {topic} link={linkId}");
            }
            else
            {
                WriteSuccess($"Mirror topic '{topic}' promoted to writable.");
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
