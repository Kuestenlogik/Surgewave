using Kuestenlogik.Surgewave.Api.Grpc.Server;

namespace Kuestenlogik.Surgewave.Broker.Startup;

/// <summary>
/// The Schema Registry's gRPC service, which its plugin makes when it is configured, after the host is built.
/// </summary>
internal static class SchemaRegistryServiceImplHolder
{
    public static SchemaRegistryServiceImpl? Instance { get; set; }
}

/// <summary>Connect's gRPC service, which its plugin makes when it is configured, after the host is built.</summary>
internal static class ConnectServiceImplHolder
{
    public static ConnectServiceImpl? Instance { get; set; }
}
