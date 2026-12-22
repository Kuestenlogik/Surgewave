using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Streams.Runtime;

internal static class BrokerAnswer
{
    extension(Exception exception)
    {
        /// <summary>
        /// The error the broker answered a request with; null for a request that got no answer. The client has one
        /// exception for the data plane and another for everything else, and wraps the former in places.
        /// </summary>
        public SurgewaveErrorCode? BrokerError => (exception, exception.InnerException) switch
        {
            (ProtocolException ex, _) => ex.ErrorCode,
            (SurgewaveProtocolException ex, _) => ex.ErrorCode,
            (InvalidOperationException, ProtocolException ex) => ex.ErrorCode,
            _ => null,
        };
    }
}
