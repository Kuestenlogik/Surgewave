using Kuestenlogik.Surgewave.Api.Grpc;
using Kuestenlogik.Surgewave.Api.Grpc.Mapping;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native.Commands;

namespace Kuestenlogik.Surgewave.Gateway.Services;

/// <summary>What the gateway answers when the cluster behind it refused a request.</summary>
internal static class GatewayStatus
{
    /// <summary>The status for <paramref name="exception"/>, with the broker's own error where it gave one.</summary>
    public static ResponseStatus Of(Exception exception) => new()
    {
        ErrorCode = exception switch
        {
            ProtocolException refused => refused.ErrorCode.ToGrpc(),
            SurgewaveProtocolException refused => refused.ErrorCode.ToGrpc(),
            // The registry's answer to the id of a cluster that is not configured.
            KeyNotFoundException => ErrorCode.InvalidRequest,
            TimeoutException => ErrorCode.RequestTimedOut,
            _ => ErrorCode.Unknown,
        },
        ErrorMessage = exception.Message,
    };
}
