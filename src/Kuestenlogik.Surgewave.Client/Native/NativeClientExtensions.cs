using Kuestenlogik.Surgewave.Client.Abstractions;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>A client that works over a native client and gives it out.</summary>
public interface INativeClientSource
{
    /// <summary>The native client; <c>null</c> before the client is connected.</summary>
    SurgewaveNativeClient? NativeClient { get; }
}

/// <summary>What this package adds to the interface of a client.</summary>
public static class NativeClientExtensions
{
    /// <summary>The operations of the native protocol on a client that is connected over it.</summary>
    extension(ISurgewaveClient client)
    {
        /// <summary>
        /// The underlying native client, for what the common interface does not have, such as transactions.
        /// <c>null</c> if the client is not connected or uses the Kafka protocol.
        /// </summary>
        public SurgewaveNativeClient? NativeClient => (client as INativeClientSource)?.NativeClient;
    }
}
