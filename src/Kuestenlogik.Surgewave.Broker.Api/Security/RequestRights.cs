using Grpc.AspNetCore.Server;
using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Http;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>What a request takes beside a token.</summary>
/// <param name="Changes">Whether it may change something.</param>
/// <param name="Roles">The roles of which one is enough for it then, beside the administrator's.</param>
public sealed record RequestRights(bool Changes, IReadOnlyList<string> Roles)
{
    /// <summary>Those of a request that only reads.</summary>
    public static RequestRights Reading { get; } = new(false, []);

    /// <summary>The rights for the request of <paramref name="context"/>, whose endpoint is known.</summary>
    public static RequestRights Of(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var metadata = context.GetEndpoint()?.Metadata;

        // The same call has the same rights over gRPC, where every request is a POST, and in its REST form. A tool of the
        // MCP server and a stream over a WebSocket make a gRPC call, which comes through here as well (#352, #355).
        if (metadata?.GetMetadata<GrpcMethodMetadata>() is { } grpc && GrpcCallRights.OfPath(grpc.Method.FullName) is { } rights)
            return rights;

        var verb = metadata?.GetMetadata<ActsAs>()?.Verb ?? context.Request.Method;
        return IsMutating(verb) ? new RequestRights(true, metadata?.GetMetadata<ChangesTakeRole>()?.Roles ?? []) : Reading;
    }

    private static bool IsMutating(string method) =>
        HttpMethods.IsPost(method) || HttpMethods.IsPut(method) ||
        HttpMethods.IsDelete(method) || HttpMethods.IsPatch(method);
}
