using Google.Protobuf;
using Google.Protobuf.Reflection;
using Google.Protobuf.WellKnownTypes;
using Kuestenlogik.Surgewave.Schema.Registry.Handlers;
using Kuestenlogik.Surgewave.Testing;
using Xunit;
using Label = Google.Protobuf.Reflection.FieldDescriptorProto.Types.Label;
using Type = Google.Protobuf.Reflection.FieldDescriptorProto.Types.Type;

namespace Kuestenlogik.Surgewave.Schema.Registry.Tests.Handlers;

/// <summary>
/// A Protobuf schema registered as a compiled descriptor in Base64, which is all a client has that got its message type from
/// generated code: accepted, and held to the same rules as the text of a .proto file.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ProtobufDescriptorSchemaTests
{
    private readonly ProtobufSchemaHandler _handler = new();

    [Fact]
    public void TheDescriptorOfAGeneratedTypeIsASchema()
    {
        // Struct has a map, a oneof, an enum and messages that name each other.
        foreach (var file in new[] { Timestamp.Descriptor.File, Struct.Descriptor.File, FileDescriptorProto.Descriptor.File })
            Assert.Equal((true, null), _handler.Validate(file.SerializedData.ToBase64()));
    }

    [Theory]
    [InlineData("")]
    [InlineData("AAAA")]
    [InlineData("bm90IGEgc2NoZW1h")]
    public void OtherBase64IsNone(string schema) => Assert.False(_handler.Validate(schema).IsValid);

    [Fact]
    public void AFieldThatChangesItsTypeIsRefused_WhicheverFormTheTwoVersionsHave()
    {
        const string text = """syntax = "proto3"; message Position { string unit = 1; double latitude = 2; }""";
        const string changedText = """syntax = "proto3"; message Position { string unit = 1; string latitude = 2; }""";
        var descriptor = Position(Type.Double);
        var changed = Position(Type.String);

        Assert.True(Check(descriptor, after: text).IsCompatible);
        Assert.True(Check(text, after: descriptor).IsCompatible);
        Assert.False(Check(changed, after: descriptor).IsCompatible);
        Assert.False(Check(changed, after: text).IsCompatible);
        Assert.False(Check(changedText, after: descriptor).IsCompatible);
    }

    [Fact]
    public void AFieldOfAMessageTypeKeepsItsName()
    {
        var nested = File(Message("Position",
            new FieldDescriptorProto { Name = "at", Number = 1, Type = Type.Message, TypeName = ".units.Position.Point", Label = Label.Repeated }));

        Assert.True(Check(nested, after: """syntax = "proto3"; message Position { repeated Point at = 1; }""").IsCompatible);
        Assert.False(Check(nested, after: """syntax = "proto3"; message Position { repeated Place at = 1; }""").IsCompatible);
    }

    [Fact]
    public void ANumberIsAFieldOfItsOwnMessage_WhereverThatIsDeclared()
    {
        const string track = """
            syntax = "proto3";
            option java_package = "de.{braces}.units"; // message Comment { string id = 1; }
            message Track {
              string id = 1;
              message Point { double id = 1; repeated Tag tags = 2; enum Kind { NONE = 0; BELOW = -1; } message Tag { bytes id = 1; } }
              oneof source { Point first = 2; string name = 3; }
              map<string, Point> named = 4;
            }
            message Unit { int64 id = 1; }
            """;
        Assert.Equal((true, null), _handler.Validate(track));
        Assert.True(Check(track, after: track).IsCompatible);

        Refused("message Tag { bytes id = 1; }", "message Tag { double id = 1; }", "Field 1 of 'Track.Point.Tag' type changed from bytes to double");
        Refused("Point first = 2;", "bool first = 2;", "Field 2 of 'Track' type changed from Point to bool");
        Refused("map<string, Point>", "map<string, bytes>", "Field 4 of 'Track' type changed from map<string,Point> to map<string,bytes>");
        Refused("message Unit { int64 id = 1; }", "", "Message 'Unit' was removed");

        void Refused(string part, string replacement, string why)
        {
            var result = Check(track.Replace(part, replacement, StringComparison.Ordinal), after: track);
            Assert.False(result.IsCompatible);
            Assert.EndsWith(why, Assert.Single(result.Messages!), StringComparison.Ordinal);
        }
    }

    [Theory]
    [InlineData("""syntax = "proto3"; message A { string a = 1; int32 b = 1; }""", "Duplicate field numbers")]
    [InlineData("""syntax = "proto3"; message A { message B { string b = 1; }""", "not closed")]
    public void WhatTheCompilerRefusesIsRefused(string schema, string why) =>
        Assert.Contains(why, _handler.Validate(schema).Error, StringComparison.Ordinal);

    private CompatibilityResult Check(string schema, string after) =>
        _handler.CheckCompatibility(schema, [new Schema { Id = 1, Subject = "s", Version = 1, SchemaString = after, SchemaType = SchemaType.Protobuf }], CompatibilityMode.Full);

    private static string Position(Type latitude) => File(Message("Position",
        new FieldDescriptorProto { Name = "unit", Number = 1, Type = Type.String, Label = Label.Optional },
        new FieldDescriptorProto { Name = "latitude", Number = 2, Type = latitude, Label = Label.Optional }));

    private static DescriptorProto Message(string name, params FieldDescriptorProto[] fields) => new() { Name = name, Field = { fields } };

    private static string File(DescriptorProto message) =>
        new FileDescriptorProto { Name = "position.proto", Package = "units", Syntax = "proto3", MessageType = { message } }.ToByteString().ToBase64();
}
