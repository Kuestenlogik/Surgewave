using System.Numerics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Avro;
using Avro.Generic;
using Avro.IO;
using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;
using Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Schema.Registry.Tests;

/// <summary>Avro as JSON for something that has no type for it (#62). Written by Apache's own implementation.</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class AvroPayloadDecoderTests
{
    private const string Everything = """
        {
          "type": "record", "name": "Order", "namespace": "shop",
          "fields": [
            {"name": "id", "type": "long"},
            {"name": "small", "type": "int"},
            {"name": "paid", "type": "boolean"},
            {"name": "ratio", "type": "float"},
            {"name": "amount", "type": "double"},
            {"name": "customer", "type": "string"},
            {"name": "raw", "type": "bytes"},
            {"name": "hash", "type": {"type": "fixed", "name": "Hash", "size": 3}},
            {"name": "state", "type": {"type": "enum", "name": "State", "symbols": ["NEW", "SENT"]}},
            {"name": "before", "type": "State"},
            {"name": "note", "type": ["null", "string"]},
            {"name": "gone", "type": ["null", "string"]},
            {"name": "tags", "type": {"type": "array", "items": "string"}},
            {"name": "counts", "type": {"type": "map", "values": "long"}},
            {"name": "place", "type": {"type": "record", "name": "Place", "namespace": "geo", "fields": [{"name": "city", "type": "string"}]}},
            {"name": "second", "type": "geo.Place"},
            {"name": "parent", "type": ["null", "Order"]}
          ]
        }
        """;

    private readonly AvroPayloadDecoder _decoder = new();

    [Fact]
    public void ARecordIsDecodedByItsSchemaAlone()
    {
        var schema = (RecordSchema)Avro.Schema.Parse(Everything);
        var parent = Order(schema, 1, null);

        AssertJson(
            """
            {"id":-9007199254740993,"small":-7,"paid":true,"ratio":0.1,"amount":12.5,"customer":"Zo\u00EB","raw":"AP8=","hash":"AQID","state":"SENT",
             "before":"NEW","note":"soon","gone":null,"tags":["a","b"],"counts":{"x":1},"place":{"city":"Kiel"},"second":{"city":"Kiel"},
             "parent":{"id":1,"small":-7,"paid":true,"ratio":0.1,"amount":12.5,"customer":"Zo\u00EB","raw":"AP8=","hash":"AQID","state":"SENT",
             "before":"NEW","note":"soon","gone":null,"tags":["a","b"],"counts":{"x":1},"place":{"city":"Kiel"},"second":{"city":"Kiel"},"parent":null}}
            """,
            Decode(Everything, Written(schema, Order(schema, -9007199254740993, parent))));
    }

    [Theory]
    [InlineData("""{"type":"int","logicalType":"date"}""", "2026-12-22T00:00:00", "\"2026-12-22\"")]
    [InlineData("""{"type":"long","logicalType":"timestamp-millis"}""", "2026-12-22T17:05:06.789", "\"2026-12-22T17:05:06.789Z\"")]
    [InlineData("""{"type":"long","logicalType":"timestamp-micros"}""", "1969-12-31T23:59:59.999999", "\"1969-12-31T23:59:59.999999Z\"")]
    public void ADateIsADate(string schema, string value, string expected) =>
        Assert.Equal(expected, Decode(schema, Written(Avro.Schema.Parse(schema),
            DateTime.Parse(value, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal))));

    [Theory]
    [InlineData("12345", "123.45")]
    [InlineData("-5", "-0.05")]
    [InlineData("0", "0.00")]
    [InlineData("-123456789012345678901234567890", "-1234567890123456789012345678.90")]
    public void ADecimalIsTheNumber(string unscaled, string expected)
    {
        const string Schema = """{"type":"bytes","logicalType":"decimal","precision":40,"scale":2}""";
        Assert.Equal(expected, Decode(Schema, Written(Avro.Schema.Parse(Schema), new AvroDecimal(BigInteger.Parse(unscaled), 2))));
    }

    [Fact]
    public void ANumberJsonDoesNotHaveIsAString()
    {
        Assert.Equal("\"NaN\"", Decode("\"double\"", BitConverter.GetBytes(double.NaN)));
        Assert.Equal("\"-Infinity\"", Decode("\"float\"", BitConverter.GetBytes(float.NegativeInfinity)));
    }

    [Fact]
    public void ABlockThatGivesItsSizeIsReadToo() =>
        Assert.Equal("[1,2]", Decode("""{"type":"array","items":"int"}""", [0x03, 0x04, 0x02, 0x04, 0x00]));

    [Fact]
    public async Task WhatTheSerializerOfThisPackageWritesIsShownToo()
    {
        var ct = TestContext.Current.CancellationToken;
        var registry = new OneSchema();
        var data = await new SchemaRegistryAvroSerializer<Point>(new AvroSerializerConfig(registry)).SerializeAsync(new Point { X = 4 }, "points", ct);

        var read = await new Client.PayloadReader(registry, _decoder).ReadAsync(data, ct);

        AssertJson("""{"X":4}""", read.Json!);
    }

    [Theory]
    [InlineData("\"string\"", new byte[] { 0x14, 0x61 })] // ten characters, one there
    [InlineData("\"string\"", new byte[] { 0x01 })] // less than none
    [InlineData("\"int\"", new byte[] { 0x02, 0x02 })] // one more
    [InlineData("\"long\"", new byte[] { 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01 })]
    [InlineData("""["null","int"]""", new byte[] { 0x04 })] // no such branch
    [InlineData("""{"type":"enum","name":"E","symbols":["A"]}""", new byte[] { 0x02 })]
    [InlineData("""{"type":"array","items":"null"}""", new byte[] { 0xFE, 0xFF, 0xFF, 0xFF, 0x0F, 0x00 })] // two billion of nothing
    [InlineData("""{"type":"record","name":"L","fields":[{"name":"n","type":["null","Missing"]}]}""", new byte[] { 0x00 })]
    [InlineData("no schema", new byte[] { 0x00 })]
    public void APayloadThatIsNotOfTheSchemaIsRefused(string schema, byte[] payload) =>
        Assert.Throws<InvalidDataException>(() => Decode(schema, payload));

    [Fact]
    public void AListWithoutAnEndIsRefusedAndNotFollowed()
    {
        const string Schema = """{"type":"record","name":"L","fields":[{"name":"n","type":["null","L"]}]}""";
        Assert.Throws<InvalidDataException>(() => Decode(Schema, [.. Enumerable.Repeat((byte)0x02, 100_000)]));
    }

    private string Decode(string schema, byte[] payload) => _decoder.DecodeToJson(new SchemaInfo { SchemaString = schema }, payload);

    private static void AssertJson(string expected, string actual) =>
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(expected), JsonNode.Parse(actual)), actual);

    private static byte[] Written(Avro.Schema schema, object value)
    {
        using var stream = new MemoryStream();
        new GenericWriter<object>(schema).Write(value, new BinaryEncoder(stream));
        return stream.ToArray();
    }

    private static GenericRecord Order(RecordSchema schema, long id, GenericRecord? parent)
    {
        var place = new GenericRecord((RecordSchema)schema["place"].Schema);
        place.Add("city", "Kiel");
        var state = (EnumSchema)schema["state"].Schema;
        var order = new GenericRecord(schema);
        foreach (var (name, value) in new (string, object?)[]
        {
            ("id", id), ("small", -7), ("paid", true), ("ratio", 0.1f), ("amount", 12.5), ("customer", "Zo\u00EB"), ("raw", new byte[] { 0, 255 }),
            ("hash", new GenericFixed((FixedSchema)schema["hash"].Schema, [1, 2, 3])), ("state", new GenericEnum(state, "SENT")),
            ("before", new GenericEnum(state, "NEW")), ("note", "soon"), ("gone", null), ("tags", new[] { "a", "b" }),
            ("counts", new Dictionary<string, object> { ["x"] = 1L }), ("place", place), ("second", place), ("parent", parent),
        })
        {
            order.Add(name, value);
        }

        return order;
    }

    private sealed class Point
    {
        public int X { get; set; }
    }

    private sealed class OneSchema : ISchemaRegistryOperations
    {
        private SchemaInfo? _schema;

        public Task<SchemaRegistrationResult> RegisterSchemaAsync(string subject, string schemaString, string schemaType, CancellationToken cancellationToken)
        {
            _schema = new SchemaInfo { Id = 7, Subject = subject, SchemaString = schemaString, SchemaType = schemaType };
            return Task.FromResult(new SchemaRegistrationResult(7, 1));
        }

        public Task<SchemaInfo?> GetSchemaByIdAsync(int schemaId, CancellationToken cancellationToken) => Task.FromResult(_schema);

        public Task<SchemaInfo?> GetSchemaByVersionAsync(string subject, int version, CancellationToken cancellationToken) => Task.FromResult(_schema);

        public Task<IReadOnlyList<int>> GetSubjectVersionsAsync(string subject, CancellationToken cancellationToken) => Task.FromResult<IReadOnlyList<int>>([1]);
    }
}
