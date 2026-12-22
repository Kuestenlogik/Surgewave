using System.Text.Json;
using System.Text.RegularExpressions;
using Google.Protobuf.Reflection;
using Kuestenlogik.Surgewave.Api.Grpc;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Mcp.Tests;

/// <summary>
/// Every call of the gRPC API is a tool of the MCP server or a stated exception (#355). The calls are read from the
/// descriptors, as <c>EveryRpcHasItsHttpFormTests</c> does, so a new one is held without being named here.
/// </summary>
public sealed partial class EveryCallHasItsToolTests
{
    [Fact]
    public void TheCallsOfEveryServiceAreFound()
    {
        // The reading itself is held: a test over no calls would hold nothing.
        var services = McpToolCatalog.Calls.Select(call => call.Service.Name).Distinct().ToList();

        Assert.Contains("ClusterService", services);
        Assert.True(services.Count >= 11, $"found {string.Join(", ", services)}");
    }

    [Fact]
    public void ACallHasItsToolOrIsAStatedException()
    {
        var withTool = McpToolCatalog.Tools.Select(tool => tool.Call.FullName);

        Assert.Equal(
            McpToolCatalog.Calls.Select(call => call.FullName).Order(StringComparer.Ordinal),
            withTool.Concat(McpToolCatalog.WithoutTool).Order(StringComparer.Ordinal));
    }

    [Fact]
    public void AnExceptionIsAConversation()
    {
        // The reason of the exceptions: no call that only takes or only sends a stream is one, and no name that is no
        // such call any more.
        var conversations = McpToolCatalog.Calls.Where(call => call is { IsClientStreaming: true, IsServerStreaming: true });

        Assert.Equal(
            conversations.Select(call => call.FullName).Order(StringComparer.Ordinal),
            McpToolCatalog.WithoutTool.Order(StringComparer.Ordinal));
    }

    [Theory]
    [InlineData("cluster_describe_quorum", true)]
    [InlineData("cluster_add_raft_voter", false)]
    [InlineData("cluster_remove_raft_voter", false)]
    public void TheQuorumCallsAreTools(string name, bool reads)
    {
        var tool = McpToolCatalog.Find(name);

        Assert.NotNull(tool);
        Assert.Equal(reads, tool.Definition.Annotations?.ReadOnlyHint);
        Assert.Equal(!reads, tool.Definition.Annotations?.DestructiveHint);
    }

    [Fact]
    public void TheNamesAreDistinctAndTakenByEveryClient()
    {
        var names = McpToolCatalog.Tools.Select(tool => tool.Definition.Name).ToList();

        Assert.Equal(names.Count, names.Distinct(StringComparer.Ordinal).Count());
        Assert.All(names, name => Assert.Matches(ToolName(), name));
    }

    [Fact]
    public void ACallSaysWhatItDoes()
    {
        // What an agent chooses a tool by is the comment of the call in its .proto file.
        var without = McpToolCatalog.Calls.Select(call => call.FullName).Where(call => ProtoComments.Of(call) is null);

        Assert.Empty(without);
    }

    [Fact]
    public void EveryArgumentIsAFieldOfTheRequestInItsJsonForm()
    {
        foreach (var tool in McpToolCatalog.Tools.Where(tool => !tool.Call.IsClientStreaming))
        {
            var properties = tool.Definition.InputSchema.GetProperty("properties").EnumerateObject().Select(p => p.Name);
            string[] added = [McpArguments.PageSizeName, McpArguments.PageToken, McpArguments.WaitMs];

            Assert.Equal(
                tool.Call.InputType.Fields.InDeclarationOrder().Select(field => field.JsonName),
                properties.Except(added));
        }
    }

    [Fact]
    public void ACallThatChangesSomethingIsNotPaged()
    {
        // A page is cut from the answer of a call that is made anew for each page.
        Assert.All(McpToolCatalog.Tools.Where(tool => tool.IsPaged), tool => Assert.True(tool.Definition.Annotations?.ReadOnlyHint));
        Assert.True(McpToolCatalog.Find("topic_list_topics")!.IsPaged);
        Assert.False(McpToolCatalog.Find("consumer_group_delete_group")!.IsPaged);
    }

    [Fact]
    public void ASchemaSaysWhatAFieldTakes()
    {
        var produce = Properties("producer_produce");
        Assert.Equal("string", produce.GetProperty("topic").GetProperty("type").GetString());
        Assert.Equal("integer", produce.GetProperty("partition").GetProperty("type").GetString());
        var record = produce.GetProperty("record").GetProperty("properties");
        Assert.Equal("base64", record.GetProperty("value").GetProperty("contentEncoding").GetString());
        Assert.Equal("string", record.GetProperty("headers").GetProperty("additionalProperties").GetProperty("type").GetString());
        // More than a JSON number carries.
        Assert.Equal(["integer", "string"], record.GetProperty("offset").GetProperty("type").EnumerateArray().Select(t => t.GetString()));

        var schema = Properties("schema_registry_register_schema");
        Assert.Equal(["AVRO", "JSON", "PROTOBUF"], schema.GetProperty("schemaType").GetProperty("enum").EnumerateArray().Select(v => v.GetString()));

        // The comment of the field, without the ticket it came with.
        Assert.Equal(
            "The node's directory id, as a UUID; empty for none.",
            Properties("cluster_add_raft_voter").GetProperty("directoryId").GetProperty("description").GetString());
    }

    [Fact]
    public void TheCommentsAreReadByTheNamesOfTheDescriptors()
    {
        var comments = new Dictionary<string, string>(StringComparer.Ordinal);
        ProtoComments.Read(
            """
            syntax = "proto3";
            package p;

            // Not of the service: an empty line is between.

            service S {
              // Calls,
              // over two lines (#12).
              rpc Call(A) returns (B) {
                option (google.api.http) = {
                  get: "/v3/call"
                };
              }
              rpc Silent(A) returns (B);
            }
            message A {
              message Inner {
                // Of the inner one.
                map<string, bytes> field = 1;
              }
              // Of the outer one.
              repeated Inner field = 1;  // trailing
            }
            """,
            comments);

        Assert.Equal(
            new Dictionary<string, string>
            {
                ["p.S.Call"] = "Calls, over two lines.",
                ["p.A.Inner.field"] = "Of the inner one.",
                ["p.A.field"] = "Of the outer one.",
            },
            comments);
    }

    private static JsonElement Properties(string tool) =>
        McpToolCatalog.Find(tool)!.Definition.InputSchema.GetProperty("properties");

    // What the model providers take as the name of a tool.
    [GeneratedRegex("^[a-z][a-z0-9_]{0,63}$")]
    private static partial Regex ToolName();
}
