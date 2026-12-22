using System.Net.Http.Json;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Protocol.Native;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The Schema Registry of the shipped broker over the native protocol: the same registry as over REST, not a way past the
/// token REST asks for, and an answer that says so where the broker has none.
/// </summary>
[Trait("Category", "Integration")]
public sealed class NativeSchemaRegistryTests
{
    private const string Schema = """{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}""";
    private const string Incompatible = """{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"total","type":"int"}]}""";

    [Fact(Timeout = 180_000)]
    public Task ASchemaRegisteredByTheNativeClientIsTheOneRestAnswersWith() =>
        WithBrokerAsync(["--Surgewave:SchemaRegistry:Enabled=true"], async (broker, client) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var registered = await client.Schema.RegisterSchemaAsync("orders-value", Schema, "AVRO", ct);

            using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };
            var versions = await http.GetFromJsonAsync<int[]>("/subjects/orders-value/versions", ct);
            Assert.Equal(1, Assert.Single(versions!));
            Assert.Equal(Schema, (await client.Schema.GetSchemaByIdAsync(registered.SchemaId, ct))!.SchemaString);

            var refused = await Assert.ThrowsAsync<SurgewaveProtocolException>(
                () => client.Schema.RegisterSchemaAsync("orders-value", Incompatible, "AVRO", ct));
            Assert.Equal(SurgewaveErrorCode.IncompatibleSchema, refused.ErrorCode);
        });

    [Fact(Timeout = 180_000)]
    public Task WhereRestTakesATokenTheNativeProtocolIsRefused() =>
        WithBrokerAsync(
            [
                "--Surgewave:SchemaRegistry:Enabled=true",
                "--Surgewave:Security:RestApiAuth:Enabled=true",
                "--Surgewave:Security:RestApiAuth:Issuer=http://127.0.0.1:1",
                "--Surgewave:Security:RestApiAuth:Audience=surgewave",
                "--Surgewave:Security:RestApiAuth:RequireHttpsMetadata=false",
            ],
            async (_, client) =>
            {
                var ct = TestContext.Current.CancellationToken;
                var change = await Assert.ThrowsAsync<SurgewaveProtocolException>(
                    () => client.Schema.RegisterSchemaAsync("orders-value", Schema, "AVRO", ct));
                Assert.Equal(SurgewaveErrorCode.AuthorizationFailed, change.ErrorCode);
                var read = await Assert.ThrowsAsync<SurgewaveProtocolException>(() => client.Schema.ListAsync(ct));
                Assert.Equal(SurgewaveErrorCode.AuthorizationFailed, read.ErrorCode);
            });

    [Fact(Timeout = 180_000)]
    public Task ABrokerWithoutARegistrySaysSo() =>
        WithBrokerAsync(["--Surgewave:SchemaRegistry:Enabled=false"], async (_, client) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var refused = await Assert.ThrowsAsync<SurgewaveProtocolException>(
                () => client.Schema.RegisterSchemaAsync("orders-value", Schema, "AVRO", ct));
            Assert.Equal(SurgewaveErrorCode.SchemaRegistryDisabled, refused.ErrorCode);
        });

    private static async Task WithBrokerAsync(string[] settings, Func<BrokerProcess, SurgewaveNativeClient, Task> test)
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Directory.CreateTempSubdirectory("surgewave-boottest-").FullName;
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct, settings);
            await using var client = new SurgewaveNativeClient(broker.BootstrapServers);
            await client.ConnectAsync(ct);
            await test(broker, client);
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }
}
