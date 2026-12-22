using System.Net;
using System.Text;
using Kuestenlogik.Surgewave.Schema.Registry.Client;
using Kuestenlogik.Surgewave.Schema.Registry.Evolution;
using Kuestenlogik.Surgewave.Schema.Registry.Handlers;
using Kuestenlogik.Surgewave.Schema.Registry.Inference;
using Kuestenlogik.Surgewave.Schema.Registry.Migration;
using Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro;
using Kuestenlogik.Surgewave.Schema.Registry.Serdes.MessagePack;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.Schema.Registry.Tests;

/// <summary>The SDK's client of the registry (#62), against the registry's own REST API over HTTP.</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class SchemaRegistryClientTests : IAsyncLifetime
{
    private const string Avro = """{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}""";
    private const string Wider = """{"type":"record","name":"Order","fields":[{"name":"id","type":"long"},{"name":"note","type":["null","string"],"default":null}]}""";

    private readonly string _data = Path.Combine(Path.GetTempPath(), "surgewave-registry-client-" + Guid.NewGuid().ToString("N"));
    private WebApplication _app = null!;
    private SchemaRegistryClient _client = null!;

    public async ValueTask InitializeAsync()
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.AddSurgewaveSchemaRegistry(new SchemaRegistryConfig { DataPath = _data });
        builder.Services.AddAvroSchemaHandler();
        builder.Services.AddJsonSchemaHandler();
        builder.Services.AddMessagePackSchemaHandler();
        builder.Services.AddSurgewaveSchemaInference(new SchemaInferenceConfig { Enabled = false });
        builder.Services.AddSurgewaveSchemaEvolution(new SchemaEvolutionConfig { Enabled = false });
        builder.Services.AddSurgewaveSchemaMigration(new SchemaMigrationConfig { Enabled = false });
        _app = builder.Build();
        _app.MapSurgewaveSchemaRegistry(mapBowireWorkbench: false);
        await _app.StartAsync(TestContext.Current.CancellationToken);
        _client = new SchemaRegistryClient(new Uri(_app.Urls.Single()));
    }

    public async ValueTask DisposeAsync()
    {
        _client.Dispose();
        await _app.DisposeAsync();
        try { Directory.Delete(_data, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task WhatIsRegisteredIsFound_ByItsSubject_ItsTopic_AndItsId()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.Empty(await _client.GetSubjectsAsync(ct));

        var first = await _client.RegisterSchemaAsync("orders-value", Avro, "AVRO", ct);
        var second = await _client.RegisterSchemaAsync("orders-value", Wider, "AVRO", ct);
        var odd = await _client.RegisterSchemaAsync("a/b c", """{"type":"object"}""", "JSON", ct);

        Assert.Equal((1, 2), (first.Version, second.Version));
        Assert.Equal(first, await _client.RegisterSchemaAsync("orders-value", Avro, "AVRO", ct));
        Assert.Equal(["a/b c", "orders-value"], (await _client.GetSubjectsAsync(ct)).Order());
        Assert.Equal([1, 2], await _client.GetSubjectVersionsAsync("orders-value", ct));

        var latest = (await _client.GetTopicSchemaAsync("orders", cancellationToken: ct))!;
        Assert.Equal((second.SchemaId, 2, "orders-value", "AVRO"), (latest.Id, latest.Version, latest.Subject, latest.SchemaType));
        Assert.Contains("note", latest.SchemaString, StringComparison.Ordinal);
        Assert.Equal(first.SchemaId, (await _client.GetSchemaByVersionAsync("orders-value", 1, ct))!.Id);
        Assert.Equal("JSON", (await _client.GetSchemaByIdAsync(odd.SchemaId, ct))!.SchemaType);
        Assert.Equal(odd.SchemaId, (await _client.GetLatestSchemaAsync("a/b c", ct))!.Id);
    }

    [Fact]
    public async Task WhatThereIsNotIsNull_AndWhatIsRefusedSaysWhy()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.Null(await _client.GetTopicSchemaAsync("orders", isKey: true, cancellationToken: ct));
        Assert.Null(await _client.GetSchemaByIdAsync(99, ct));
        Assert.Empty(await _client.GetSubjectVersionsAsync("orders-value", ct));

        var refused = await Assert.ThrowsAsync<SchemaRegistryException>(() => _client.RegisterSchemaAsync("orders-value", "{ torn", "AVRO", ct));
        Assert.Equal((HttpStatusCode.BadRequest, 42201), (refused.StatusCode, refused.ErrorCode));
        Assert.Contains("Invalid schema", refused.Message, StringComparison.Ordinal);

        // It was registered as Avro, and refused for being none.
        refused = await Assert.ThrowsAsync<SchemaRegistryException>(() => _client.RegisterSchemaAsync("orders-value", "x", "XML", ct));
        Assert.Contains("Unknown schema type 'XML'", refused.Message, StringComparison.Ordinal);

        // An address where something else answers is not a registry without schemas.
        using var wrong = new SchemaRegistryClient(new Uri(_app.Urls.Single() + "/nowhere"));
        Assert.Equal(HttpStatusCode.NotFound, (await Assert.ThrowsAsync<SchemaRegistryException>(() => wrong.GetSubjectsAsync(ct))).StatusCode);
    }

    [Fact]
    public async Task ARecordIsReadAsJsonByTheSchemaItNames()
    {
        var ct = TestContext.Current.CancellationToken;
        var reader = new PayloadReader(_client, new AvroPayloadDecoder(), new MessagePackPayloadDecoder());

        var avro = await _client.RegisterSchemaAsync("orders-value", Avro, "AVRO", ct);
        var read = await reader.ReadAsync(Framed(avro.SchemaId, [0x54]), ct);
        Assert.Equal("""{"id":42}""", read.Json);
        Assert.Equal(avro.SchemaId, read.Schema!.Id);

        // Its own serializer registers it over the same client.
        var packed = await new SchemaRegistryMessagePackSerializer<int[]>(new MessagePackSerializerConfig(_client)).SerializeAsync([1, 2], "numbers", ct);
        read = await reader.ReadAsync(packed, ct);
        Assert.Equal("[1,2]", read.Json);
        Assert.Equal("MSGPACK", read.Schema!.SchemaType);

        var json = await _client.RegisterSchemaAsync("events-value", """{"type":"object"}""", "JSON", ct);
        Assert.Equal("""{"a":1}""", (await reader.ReadAsync(Framed(json.SchemaId, """{"a":1}"""u8), ct)).Json);
        Assert.Equal("""{"a":1}""", (await reader.ReadAsync("""{"a":1}"""u8.ToArray(), ct)).Json);
    }

    [Fact]
    public async Task WhatCannotBeReadSaysWhy()
    {
        var ct = TestContext.Current.CancellationToken;
        var avro = await _client.RegisterSchemaAsync("orders-value", Avro, "AVRO", ct);
        var reader = new PayloadReader(_client, new AvroPayloadDecoder());

        foreach (var (data, because) in new (byte[], string)[]
        {
            (Framed(avro.SchemaId, []), "ends before"),
            (Framed(4711, [1]), "no schema with the id 4711"),
            ([0xC3, 0x28], "not JSON"),
            ([], "not JSON"),
        })
        {
            var read = await reader.ReadAsync(data, ct);
            Assert.Null(read.Json);
            Assert.Contains(because, read.Error, StringComparison.Ordinal);
        }

        var none = await new PayloadReader(_client).ReadAsync(Framed(avro.SchemaId, [2]), ct);
        Assert.Contains("no decoder for the schema type AVRO", none.Error, StringComparison.Ordinal);
        Assert.Equal(avro.SchemaId, none.Schema!.Id);
    }

    private static byte[] Framed(int id, ReadOnlySpan<byte> payload)
    {
        var data = new byte[SchemaRegistryWireFormat.HeaderSize + payload.Length];
        SchemaRegistryWireFormat.WriteHeader(data, id);
        payload.CopyTo(data.AsSpan(SchemaRegistryWireFormat.HeaderSize));
        return data;
    }
}
