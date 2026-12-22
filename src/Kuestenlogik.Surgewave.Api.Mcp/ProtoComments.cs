using System.Text.RegularExpressions;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// The comments of the calls and fields in the <c>.proto</c> files, by full name. They are what the gRPC API says about
/// itself, so the tools say it with them.
/// </summary>
internal static partial class ProtoComments
{
    private static readonly Dictionary<string, string> Comments = ReadAll();

    /// <summary>The comment above the declaration of <paramref name="fullName"/>, on one line; null without one.</summary>
    internal static string? Of(string fullName) => Comments.GetValueOrDefault(fullName);

    private static Dictionary<string, string> ReadAll()
    {
        var comments = new Dictionary<string, string>(StringComparer.Ordinal);
        var assembly = typeof(ProtoComments).Assembly;
        foreach (var name in assembly.GetManifestResourceNames().Where(name => name.EndsWith(".proto", StringComparison.Ordinal)))
        {
            using var reader = new StreamReader(assembly.GetManifestResourceStream(name)!);
            Read(reader.ReadToEnd(), comments);
        }
        return comments;
    }

    /// <summary>Reads the comments of one file, which declares one thing a line.</summary>
    internal static void Read(string proto, Dictionary<string, string> comments)
    {
        // What the braces that are open belong to; an option or a oneof adds no name.
        var scopes = new Stack<string>();
        var package = "";
        var comment = new List<string>();
        foreach (var line in proto.Split('\n').Select(line => line.Trim()))
        {
            if (line.StartsWith("//", StringComparison.Ordinal))
            {
                comment.Add(line[2..].Trim());
                continue;
            }

            if (Package().Match(line) is { Success: true } declared)
                package = declared.Groups[1].Value;

            var scope = scopes.TryPeek(out var open) ? open : package;
            var name = Named().Match(line) is { Success: true } named ? $"{scope}.{named.Groups[1].Value}" : null;
            if (name is not null && comment.Count > 0)
                comments[name] = Ticket().Replace(string.Join(' ', comment), "");
            comment.Clear();

            // A call belongs to its service, and what is in its braces is no declaration.
            for (var i = 0; i < line.Count(c => c == '{'); i++)
                scopes.Push(name is not null && i == 0 ? name : scope);
            for (var i = 0; i < line.Count(c => c == '}'); i++)
                scopes.Pop();
        }
    }

    [GeneratedRegex(@"^package\s+([\w.]+)\s*;")]
    private static partial Regex Package();

    // "message Name {", "rpc Name(...)", or a field: "repeated type name = 1;".
    [GeneratedRegex(@"^(?:(?:message|enum|service|rpc)\s+(?=\w)|(?:(?:repeated|optional)\s+)?(?:map<[^>]+>|(?!option\b)[\w.]+)\s+(?=\w+\s*=\s*\d+))(\w+)")]
    private static partial Regex Named();

    [GeneratedRegex(@"\s*\(#\d+\)")]
    private static partial Regex Ticket();
}
