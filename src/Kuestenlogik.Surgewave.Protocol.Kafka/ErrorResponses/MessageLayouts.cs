using System.Globalization;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// The layouts of the requests the broker takes and of their responses, as Kafka's message definitions declare them.
/// Read from <c>MessageLayouts.txt</c>, which <c>scripts/generate-kafka-message-layouts.mjs</c> writes from those
/// definitions, when the first error response is built: a broker that fails no request never reads it.
/// </summary>
internal static class MessageLayouts
{
    private static readonly Lazy<(Dictionary<short, MessageLayout> Requests, Dictionary<short, MessageLayout> Responses)> s_layouts = new(Read);

    /// <summary>The request and the response of the API, or null where Kafka's definitions do not have them.</summary>
    public static (MessageLayout Request, MessageLayout Response)? Of(ApiKey apiKey)
        => s_layouts.Value.Requests.TryGetValue((short)apiKey, out var request) && s_layouts.Value.Responses.TryGetValue((short)apiKey, out var response)
            ? (request, response)
            : null;

    private static (Dictionary<short, MessageLayout> Requests, Dictionary<short, MessageLayout> Responses) Read()
    {
        var requests = new Dictionary<short, MessageLayout>();
        var responses = new Dictionary<short, MessageLayout>();
        // The field lists that are open, by depth: a field one deeper than the one before belongs to that one.
        var open = new List<List<FieldLayout>>();

        using var stream = typeof(MessageLayouts).Assembly.GetManifestResourceStream("MessageLayouts.txt")
            ?? throw new InvalidOperationException("MessageLayouts.txt is not embedded in the assembly.");
        using var reader = new StreamReader(stream);
        while (reader.ReadLine() is { } line)
        {
            var depth = line.Length - line.AsSpan().TrimStart(' ').Length;
            var parts = line[depth..].Split(' ');
            var fields = new List<FieldLayout>();
            open.RemoveRange(depth, open.Count - depth);
            open.Add(fields);

            if (depth == 0)
            {
                var layout = new MessageLayout(parts[2], VersionSpan.Parse(parts[3]), VersionSpan.Parse(parts[4]), fields);
                (parts[0] == "request" ? requests : responses).Add(short.Parse(parts[1], CultureInfo.InvariantCulture), layout);
                continue;
            }

            open[depth - 1].Add(new FieldLayout(
                parts[0],
                parts[1].TrimStart('[', ']'),
                parts[1].StartsWith('['),
                VersionSpan.Parse(parts[2]),
                VersionSpan.Parse(parts[3]),
                parts[4] != "-",
                parts[5] == "-" ? null : parts[5],
                fields));
        }

        return (requests, responses);
    }
}

/// <summary>A message: its fields, the versions it has, and those of them with compact lengths and tagged fields.</summary>
internal sealed record MessageLayout(string Name, VersionSpan Versions, VersionSpan Flexible, IReadOnlyList<FieldLayout> Fields);

/// <summary>A field of a message or a structure.</summary>
/// <param name="Name">The name of the topic.</param>
/// <param name="Type">Kafka's name for the type of the field, or of an array's elements; <c>struct</c> for a structure.</param>
/// <param name="IsArray">Whether the field is an array.</param>
/// <param name="Versions">The versions of the message that have the field.</param>
/// <param name="Nullable">The versions in which the field can be null.</param>
/// <param name="IsTagged">Whether the field is a tagged field.</param>
/// <param name="Default">The value Kafka gives a field that is not set, where it is not the type's zero.</param>
/// <param name="Fields">The fields of a nested structure.</param>
internal sealed record FieldLayout(
    string Name, string Type, bool IsArray, VersionSpan Versions, VersionSpan Nullable, bool IsTagged, string? Default, IReadOnlyList<FieldLayout> Fields)
{
    /// <summary>Whether the field, in the version, is where an error code goes.</summary>
    public bool IsErrorCode(short version)
        => Type == "int16" && !IsArray && Name is "ErrorCode" or "PartitionErrorCode" && Versions.Contains(version);

    /// <summary>Whether the elements of the array say, in the version, whether they failed: themselves or in an array of theirs.</summary>
    public bool ReportsErrors(short version)
        => IsArray && Versions.Contains(version) && Fields.Any(field => field.IsErrorCode(version) || field.ReportsErrors(version));
}

/// <summary>Kafka's notation of versions: <c>none</c>, <c>3</c>, <c>3+</c> or <c>3-5</c>.</summary>
internal readonly record struct VersionSpan(short Min, short Max)
{
    public bool Contains(short version) => version >= Min && version <= Max;

    public static VersionSpan Parse(string text)
    {
        if (text == "none")
            return new VersionSpan(1, 0);
        if (text.EndsWith('+'))
            return new VersionSpan(short.Parse(text.AsSpan(0, text.Length - 1), CultureInfo.InvariantCulture), short.MaxValue);
        var dash = text.IndexOf('-', StringComparison.Ordinal);
        var min = short.Parse(dash < 0 ? text : text.AsSpan(0, dash), CultureInfo.InvariantCulture);
        return new VersionSpan(min, dash < 0 ? min : short.Parse(text.AsSpan(dash + 1), CultureInfo.InvariantCulture));
    }
}
