namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// Marks a gRPC request that carries the call of a tool, as a feature of its <c>HttpContext</c>. It is a request of
/// the broker's own pipeline and passes the same gates as one from outside.
/// </summary>
/// <param name="Verb">The HTTP verb of the call's REST form, by which a gate tells a reading call from a changing one:
/// the gRPC request itself is a POST in either case.</param>
public sealed record McpCall(string Verb);

/// <summary>
/// Marks the endpoint of the MCP server. Its requests are POSTs whatever tool they call, so a gate asks for a caller
/// here and judges what that caller may do on the <see cref="McpCall"/>.
/// </summary>
public sealed class McpEndpoint;
