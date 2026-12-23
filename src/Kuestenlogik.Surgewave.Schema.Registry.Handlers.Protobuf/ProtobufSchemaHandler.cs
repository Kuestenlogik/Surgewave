using System.Globalization;
using System.Text.RegularExpressions;
using Kuestenlogik.Surgewave.Schema.Registry;
using Kuestenlogik.Surgewave.Schema.Registry.Vectors;

namespace Kuestenlogik.Surgewave.Schema.Registry.Handlers;

/// <summary>
/// Schema type handler for Protocol Buffers schemas.
/// Uses regex-based parsing for field definitions and wire type compatibility. A schema is the text of a .proto file or its
/// compiled descriptor in Base64; the two can follow each other as versions of one subject.
/// </summary>
public sealed partial class ProtobufSchemaHandler : ISchemaTypeHandler
{
    /// <inheritdoc/>
    public string TypeName => "PROTOBUF";

    // Protobuf scalar types
    private static readonly HashSet<string> ScalarTypes =
    [
        "double", "float", "int32", "int64", "uint32", "uint64",
        "sint32", "sint64", "fixed32", "fixed64", "sfixed32", "sfixed64",
        "bool", "string", "bytes"
    ];

    /// <inheritdoc/>
    public (bool IsValid, string? Error) Validate(string schemaString)
    {
        try
        {
            var parsed = ParseProtobufSchema(SerializedDescriptor.ToText(schemaString));

            if (!parsed.Balanced)
            {
                return (false, "Invalid protobuf schema: a block is not closed");
            }

            // Check for syntax declaration (proto3 is recommended)
            if (string.IsNullOrEmpty(parsed.Syntax))
            {
                // proto2 doesn't require syntax declaration, but warn if completely missing message
                if (parsed.Messages.Count == 0 && parsed.Enums.Count == 0 && parsed.Services.Count == 0)
                {
                    return (false, "Invalid protobuf schema: no message, enum, or service definitions found");
                }
            }

            // Validate field numbers (1-536870911, excluding 19000-19999 reserved range)
            foreach (var (msgName, message) in parsed.Messages)
            {
                foreach (var fieldNum in message.Fields.Select(f => f.Number))
                {
                    if (fieldNum < 1 || fieldNum > 536870911)
                    {
                        return (false, $"Invalid field number {fieldNum} in message '{msgName}': must be between 1 and 536870911");
                    }
                    if (fieldNum >= 19000 && fieldNum <= 19999)
                    {
                        return (false, $"Invalid field number {fieldNum} in message '{msgName}': 19000-19999 are reserved by the Protocol Buffers implementation");
                    }
                }

                // Check for duplicate field numbers
                var fieldNumbers = message.Fields.Select(f => f.Number).ToList();
                var duplicates = fieldNumbers.GroupBy(n => n).Where(g => g.Count() > 1).Select(g => g.Key);
                if (duplicates.Any())
                {
                    return (false, $"Duplicate field numbers in message '{msgName}': {string.Join(", ", duplicates)}");
                }

                // Check for duplicate field names
                var fieldNames = message.Fields.Select(f => f.Name).ToList();
                var duplicateNames = fieldNames.GroupBy(n => n).Where(g => g.Count() > 1).Select(g => g.Key);
                if (duplicateNames.Any())
                {
                    return (false, $"Duplicate field names in message '{msgName}': {string.Join(", ", duplicateNames)}");
                }
            }

            // Validate enum values
            foreach (var (enumName, pbEnum) in parsed.Enums)
            {
                // In proto3, first enum value must be 0
                if (parsed.Syntax == "proto3" && pbEnum.Values.Count > 0)
                {
                    var firstValue = pbEnum.Values.Values.First();
                    if (firstValue != 0)
                    {
                        return (false, $"In proto3, first enum value in '{enumName}' must be 0");
                    }
                }
            }

            // Validate field types are valid
            foreach (var (msgName, message) in parsed.Messages)
            {
                foreach (var field in message.Fields)
                {
                    // Type could be scalar, message reference, enum, or map
                    var fieldType = field.Type;

                    // Check for map type
                    if (fieldType.StartsWith("map<", StringComparison.Ordinal))
                    {
                        continue; // Map types have their own validation
                    }

                    // Strip repeated prefix if present
                    if (fieldType.StartsWith("repeated ", StringComparison.OrdinalIgnoreCase))
                    {
                        fieldType = fieldType["repeated ".Length..];
                    }

                    // Check if it's a known scalar type or a defined message/enum
                    if (!ScalarTypes.Contains(fieldType) &&
                        !parsed.Messages.ContainsKey(fieldType) &&
                        !parsed.Enums.ContainsKey(fieldType) &&
                        !fieldType.Contains('.')) // Allow fully qualified names
                    {
                        // Don't fail, just log warning - could be an external type reference
                    }
                }
            }

            // Vector fields (#14): [(surgewave.vector).dim = N] only on repeated float/double.
            foreach (var (msgName, message) in parsed.Messages)
            {
                foreach (var field in message.Fields)
                {
                    if (field.VectorError is { } vectorError)
                    {
                        return (false, $"Field '{msgName}.{field.Name}': {vectorError}");
                    }
                }
            }

            return (true, null);
        }
        catch (Exception ex)
        {
            return (false, $"Failed to parse protobuf schema: {ex.Message}");
        }
    }

    /// <summary>
    /// Reads the field option <c>[(surgewave.vector).dim = N]</c> (#14). dtype is determined by the
    /// scalar type (float → f32, double → f64) — there is deliberately no dtype option of its own,
    /// it could only contradict the wire type.
    /// </summary>
    private static (VectorType? Vector, string? Error) ReadVectorOption(
        string optionsText, string fieldType, bool isRepeated)
    {
        if (string.IsNullOrEmpty(optionsText))
        {
            return (null, null);
        }

        var match = VectorOptionRegex().Match(optionsText);
        if (!match.Success)
        {
            return (null, optionsText.Contains("surgewave.vector", StringComparison.OrdinalIgnoreCase)
                ? "malformed vector option; expected [(surgewave.vector).dim = <positive integer>]"
                : null);
        }

        if (!isRepeated)
        {
            return (null, "the vector option is only valid on a repeated field");
        }

        VectorDtype dtype;
        switch (fieldType)
        {
            case "float": dtype = VectorDtype.F32; break;
            case "double": dtype = VectorDtype.F64; break;
            default:
                return (null, $"the vector option is only valid on float or double fields, got '{fieldType}'");
        }

        if (!long.TryParse(match.Groups[1].Value, out var dim))
        {
            return (null, "vector dim must be a positive integer");
        }

        if (VectorType.ValidateDim(dim) is { } dimError)
        {
            return (null, dimError);
        }

        return (new VectorType((int)dim, dtype), null);
    }

    private static ProtobufSchema ParseProtobufSchema(string schemaString)
    {
        var schema = new ProtobufSchema();
        var content = RemoveComments(schemaString);

        // Parse syntax
        var syntaxMatch = SyntaxRegex().Match(content);
        if (syntaxMatch.Success)
        {
            schema.Syntax = syntaxMatch.Groups[1].Value;
        }

        // Parse package
        var packageMatch = PackageRegex().Match(content);
        if (packageMatch.Success)
        {
            schema.Package = packageMatch.Groups[1].Value;
        }

        // What is quoted is text and no structure.
        ParseBlock(QuotedRegex().Replace(content, "\"\""), scope: "", schema, message: null);
        return schema;
    }

    /// <summary>
    /// Reads what lies between two braces, or the whole file: the blocks in it by what they are, each with what lies in it,
    /// and then the fields that are left.
    /// </summary>
    private static void ParseBlock(string content, string scope, ProtobufSchema schema, ProtobufMessage? message)
    {
        var own = new System.Text.StringBuilder();
        var statement = 0;
        for (var i = 0; i < content.Length; i++)
        {
            if (content[i] is ';' or '}')
            {
                own.Append(content, statement, i + 1 - statement);
                statement = i + 1;
            }
            else if (content[i] == '{')
            {
                var end = EndOfBlock(content, i);
                if (end < 0)
                {
                    schema.Balanced = false;
                    end = content.Length;
                }

                var header = content[statement..i].Trim();
                var body = content[(i + 1)..end];
                var match = BlockHeaderRegex().Match(header);
                var name = scope + match.Groups[2].Value;
                switch (match.Groups[1].Value)
                {
                    case "message":
                        var nested = new ProtobufMessage { Name = name };
                        schema.Messages[name] = nested;
                        ParseBlock(body, name + ".", schema, nested);
                        break;
                    case "enum":
                        schema.Enums[name] = ParseEnum(name, body);
                        break;
                    case "service":
                        schema.Services.Add(name);
                        break;
                    case "oneof":
                        // Its fields are the message's.
                        own.Append(body);
                        break;
                    default:
                        // A group is a field with a block; the block of an option or an extension says nothing here.
                        own.Append(header).Append(';');
                        break;
                }

                i = end;
                statement = Math.Min(end + 1, content.Length);
            }
        }

        own.Append(content, statement, content.Length - statement);
        message?.Fields.AddRange(ParseFields(own.ToString()));
    }

    private static int EndOfBlock(string content, int open)
    {
        var depth = 0;
        for (var i = open; i < content.Length; i++)
        {
            if (content[i] == '{')
                depth++;
            else if (content[i] == '}' && --depth == 0)
                return i;
        }
        return -1;
    }

    private static ProtobufEnum ParseEnum(string name, string content)
    {
        var pbEnum = new ProtobufEnum { Name = name };
        foreach (Match value in EnumValueRegex().Matches(content))
        {
            pbEnum.Values[value.Groups[1].Value] = int.Parse(value.Groups[2].Value, CultureInfo.InvariantCulture);
        }
        return pbEnum;
    }

    private static IEnumerable<ProtobufField> ParseFields(string content)
    {
        foreach (Match match in FieldPatternRegex().Matches(content))
        {
            var modifier = match.Groups[1].Value.ToLowerInvariant();
            var type = WhitespaceRegex().Replace(match.Groups[2].Value, "");
            var (vector, vectorError) = ReadVectorOption(match.Groups[5].Value, type, isRepeated: modifier == "repeated");
            yield return new ProtobufField
            {
                Name = match.Groups[3].Value,
                Type = type,
                Number = int.Parse(match.Groups[4].Value, CultureInfo.InvariantCulture),
                IsRequired = modifier == "required",
                IsRepeated = modifier == "repeated",
                Vector = vector,
                VectorError = vectorError
            };
        }
    }

    private static string RemoveComments(string input)
    {
        // Remove single-line comments
        input = SingleLineCommentRegex().Replace(input, "");
        // Remove multi-line comments
        input = MultiLineCommentRegex().Replace(input, "");
        return input;
    }

    /// <inheritdoc/>
    public CompatibilityResult CheckCompatibility(
        string newSchemaString,
        IReadOnlyList<Schema> existingSchemas,
        CompatibilityMode mode)
    {
        if (mode == CompatibilityMode.None || existingSchemas.Count == 0)
        {
            return new CompatibilityResult(true);
        }

        var errors = new List<string>();
        var newMessages = ParseProtobufSchema(SerializedDescriptor.ToText(newSchemaString)).Messages;

        foreach (var existing in existingSchemas)
        {
            var existingMessages = ParseProtobufSchema(SerializedDescriptor.ToText(existing.SchemaString)).Messages;

            var (backward, forward) = mode switch
            {
                CompatibilityMode.Backward or CompatibilityMode.BackwardTransitive => (true, false),
                CompatibilityMode.Forward or CompatibilityMode.ForwardTransitive => (false, true),
                CompatibilityMode.Full or CompatibilityMode.FullTransitive => (true, true),
                _ => (false, false)
            };

            // Field numbers are those of one message: 1 in one and 1 in another have nothing to do with each other.
            foreach (var (name, existingMessage) in existingMessages)
            {
                if (!newMessages.TryGetValue(name, out var newMessage))
                {
                    if (backward)
                    {
                        errors.Add($"Backward compatibility error with version {existing.Version}: Message '{name}' was removed");
                    }
                    continue;
                }

                var existingFields = existingMessage.Fields.DistinctBy(f => f.Number).ToDictionary(f => f.Number);
                foreach (var newField in newMessage.Fields)
                {
                    if (!existingFields.TryGetValue(newField.Number, out var existingField))
                    {
                        continue;
                    }

                    // The same whoever reads: the wire types are compatible in both directions or in none.
                    if ((backward || forward) && !AreProtobufTypesCompatible(newField.Type, existingField.Type))
                    {
                        errors.Add($"{(backward ? "Backward" : "Forward")} compatibility error with version {existing.Version}: " +
                            $"Field {newField.Number} of '{name}' type changed from {existingField.Type} to {newField.Type}");
                    }

                    // Vector rule (#14): being a vector, dim and dtype must not change — breaking in both directions.
                    if (VectorType.CheckCompatible(newField.Vector, existingField.Vector) is { } vectorError)
                    {
                        errors.Add($"Vector compatibility error with version {existing.Version}: Field {newField.Number} ('{newField.Name}'): {vectorError}");
                    }
                }
            }

            if (forward)
            {
                foreach (var name in newMessages.Keys.Where(name => !existingMessages.ContainsKey(name)))
                {
                    errors.Add($"Forward compatibility error with version {existing.Version}: Message '{name}' was added");
                }
            }
        }

        return new CompatibilityResult(errors.Count == 0, errors.Count > 0 ? errors : null);
    }

    private static bool AreProtobufTypesCompatible(string type1, string type2)
    {
        if (string.Equals(type1, type2, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        // Protobuf wire type compatibility groups
        var wireTypeGroups = new[]
        {
            new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "int32", "int64", "uint32", "uint64", "sint32", "sint64", "bool", "enum" },
            new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "fixed64", "sfixed64", "double" },
            new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "fixed32", "sfixed32", "float" },
            new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "string", "bytes" }
        };

        foreach (var group in wireTypeGroups)
        {
            if (group.Contains(type1) && group.Contains(type2))
            {
                return true;
            }
        }

        return false;
    }

    [GeneratedRegex(@"(?:\b(optional|required|repeated)\s+)?(map\s*<[^>]*>|\w+)\s+(\w+)\s*=\s*(\d+)\s*(?:\[([^\]]*)\])?", RegexOptions.IgnoreCase)]
    private static partial Regex FieldPatternRegex();

    // Field option [(surgewave.vector).dim = 768] — the only accepted notation.
    [GeneratedRegex(@"\(\s*surgewave\.vector\s*\)\s*\.\s*dim\s*=\s*(\d+)")]
    private static partial Regex VectorOptionRegex();

    [GeneratedRegex(@"//[^\n]*")]
    private static partial Regex SingleLineCommentRegex();

    [GeneratedRegex(@"/\*[\s\S]*?\*/")]
    private static partial Regex MultiLineCommentRegex();

    [GeneratedRegex(@"syntax\s*=\s*""(proto[23])""")]
    private static partial Regex SyntaxRegex();

    [GeneratedRegex(@"package\s+([\w.]+)\s*;")]
    private static partial Regex PackageRegex();

    [GeneratedRegex(@"^(message|enum|service|oneof)\s+(\w+)$")]
    private static partial Regex BlockHeaderRegex();

    [GeneratedRegex("""\"[^\"\n]*\"|'[^'\n]*'""")]
    private static partial Regex QuotedRegex();

    [GeneratedRegex(@"\s+")]
    private static partial Regex WhitespaceRegex();

    [GeneratedRegex(@"(\w+)\s*=\s*(-?\d+)")]
    private static partial Regex EnumValueRegex();

    private sealed class ProtobufSchema
    {
        public string? Syntax { get; set; }
        public bool Balanced { get; set; } = true;
        public string? Package { get; set; }
        public Dictionary<string, ProtobufMessage> Messages { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, ProtobufEnum> Enums { get; } = new(StringComparer.Ordinal);
        public List<string> Services { get; } = new();
    }

    private sealed class ProtobufMessage
    {
        public required string Name { get; init; }
        public List<ProtobufField> Fields { get; } = [];
    }

    private sealed class ProtobufField
    {
        public required string Name { get; init; }
        public required string Type { get; init; }
        public required int Number { get; init; }
        public bool IsRequired { get; init; }
        public bool IsRepeated { get; init; }
        public VectorType? Vector { get; init; }
        public string? VectorError { get; init; }
    }

    private sealed class ProtobufEnum
    {
        public required string Name { get; init; }
        public Dictionary<string, int> Values { get; } = new(StringComparer.Ordinal);
    }
}
