using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using Google.Protobuf;
using Google.Protobuf.Reflection;

namespace Kuestenlogik.Surgewave.Schema.Registry.Handlers;

/// <summary>
/// The other form a Protocol Buffers schema is registered in: not the text of the .proto file but its compiled
/// <c>FileDescriptorProto</c> in Base64, which is what a client without the text has (<c>Descriptor.File.SerializedData</c>).
/// </summary>
internal static class SerializedDescriptor
{
    /// <summary>
    /// The .proto text of a schema in either form. Only what the rules look at is written: the messages with their fields,
    /// the enums and the services, not the options and the reserved ranges.
    /// </summary>
    public static string ToText(string schemaString) => TryRead(schemaString, out var file) ? Write(file) : schemaString;

    private static bool TryRead(string schemaString, [NotNullWhen(true)] out FileDescriptorProto? file)
    {
        file = null;
        // The text of a schema has braces, and Base64 has none.
        var bytes = new byte[schemaString.Length / 4 * 3 + 3];
        if (!Convert.TryFromBase64String(schemaString, bytes, out var length) || length == 0)
            return false;

        try
        {
            file = FileDescriptorProto.Parser.ParseFrom(bytes, 0, length);
        }
        catch (InvalidProtocolBufferException)
        {
            return false;
        }

        if (file.MessageType.Count + file.EnumType.Count + file.Service.Count > 0)
            return true;
        file = null;
        return false;
    }

    private static string Write(FileDescriptorProto file)
    {
        var text = new StringBuilder();
        text.AppendLine(CultureInfo.InvariantCulture, $"syntax = \"{(file.Syntax == "proto3" ? "proto3" : "proto2")}\";");
        if (file.Package.Length > 0)
            text.AppendLine(CultureInfo.InvariantCulture, $"package {file.Package};");
        foreach (var message in file.MessageType)
            Write(text, message);
        foreach (var type in file.EnumType)
            Write(text, type);
        foreach (var service in file.Service)
            text.AppendLine(CultureInfo.InvariantCulture, $"service {service.Name} {{}}");
        return text.ToString();
    }

    private static void Write(StringBuilder text, DescriptorProto message)
    {
        text.AppendLine(CultureInfo.InvariantCulture, $"message {message.Name} {{");
        foreach (var field in message.Field)
        {
            // A map is a repeated message of a type that is made up for it.
            var entry = message.NestedType.FirstOrDefault(
                type => type.Options?.MapEntry == true && field.TypeName.EndsWith($".{message.Name}.{type.Name}", StringComparison.Ordinal));
            text.AppendLine(entry is null
                ? $"{Label(field)}{TypeOf(field)} {field.Name} = {field.Number};"
                : $"map<{TypeOf(entry.Field[0])}, {TypeOf(entry.Field[1])}> {field.Name} = {field.Number};");
        }

        foreach (var type in message.NestedType.Where(type => type.Options?.MapEntry != true))
            Write(text, type);
        foreach (var type in message.EnumType)
            Write(text, type);
        text.AppendLine("}");
    }

    private static void Write(StringBuilder text, EnumDescriptorProto type)
    {
        text.AppendLine(CultureInfo.InvariantCulture, $"enum {type.Name} {{");
        foreach (var value in type.Value)
            text.AppendLine(CultureInfo.InvariantCulture, $"{value.Name} = {value.Number};");
        text.AppendLine("}");
    }

    private static string Label(FieldDescriptorProto field) => field.Label switch
    {
        FieldDescriptorProto.Types.Label.Repeated => "repeated ",
        FieldDescriptorProto.Types.Label.Required => "required ",
        _ => "",
    };

    private static string TypeOf(FieldDescriptorProto field) => field.Type switch
    {
        // .package.Outer.Inner; the text of a schema has the name as it is written there, mostly the last part.
        FieldDescriptorProto.Types.Type.Message or FieldDescriptorProto.Types.Type.Enum or FieldDescriptorProto.Types.Type.Group
            => field.TypeName[(field.TypeName.LastIndexOf('.') + 1)..],
        var scalar => scalar.ToString().ToLowerInvariant(),
    };
}
