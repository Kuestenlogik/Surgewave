using System.CommandLine;
using System.CommandLine.Parsing;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Cli.Commands.Config;

/// <summary>
/// Turns a Kafka broker's <c>server.properties</c> into Surgewave's own configuration (surgewave config from-kafka).
/// The JSON goes to standard output, what could not be taken over to standard error.
/// </summary>
internal sealed class ConfigFromKafkaCommand : Command
{
    private static readonly JsonSerializerOptions Indented = new() { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private readonly Argument<string> _fileArg = new("file") { Description = "The Kafka broker's server.properties" };

    public ConfigFromKafkaCommand() : base("from-kafka", "Translate a Kafka broker's server.properties into the Surgewave section of an appsettings.json")
    {
        Arguments.Add(_fileArg);
        this.SetAction((ParseResult parseResult, CancellationToken _) => Task.FromResult(Execute(parseResult.GetValue(_fileArg)!)));
    }

    private static int Execute(string file)
    {
        if (!File.Exists(file))
        {
            System.Console.Error.WriteLine($"No such file: {file}");
            return 1;
        }

        KafkaPropertiesTranslation translation;
        using (var reader = File.OpenText(file))
            translation = KafkaProperties.Translate(KafkaProperties.Parse(reader));

        foreach (var name in translation.Unknown)
            System.Console.Error.WriteLine($"ignored: {name} has no counterpart");
        foreach (var error in translation.Errors)
            System.Console.Error.WriteLine($"error: {error}");

        System.Console.WriteLine(ToJson(translation.Settings).ToJsonString(Indented));
        return translation.Errors.Count == 0 ? 0 : 1;
    }

    private static JsonObject ToJson(IReadOnlyDictionary<string, string> settings)
    {
        var section = new JsonObject();
        foreach (var (path, value) in settings)
        {
            var names = path.Split(':');
            JsonNode node = section;
            for (var i = 0; i < names.Length - 1; i++)
                node = Child(node, names[i], () => char.IsAsciiDigit(names[i + 1][0]) ? new JsonArray() : new JsonObject());
            Child(node, names[^1], () => Value(value));
        }

        return new JsonObject { ["Surgewave"] = section };
    }

    // The settings are in order, so the elements of a list come one after the other.
    private static JsonNode Child(JsonNode parent, string name, Func<JsonNode> create)
    {
        if (parent is JsonArray list)
        {
            var index = int.Parse(name, System.Globalization.CultureInfo.InvariantCulture);
            while (list.Count <= index)
                list.Add(null);
            return list[index] ??= create();
        }

        return ((JsonObject)parent)[name] ??= create();
    }

    private static JsonNode Value(string value)
        => bool.TryParse(value, out var flag) ? JsonValue.Create(flag)
            : long.TryParse(value, System.Globalization.NumberStyles.AllowLeadingSign, System.Globalization.CultureInfo.InvariantCulture, out var number) ? JsonValue.Create(number)
            : JsonValue.Create(value);
}
