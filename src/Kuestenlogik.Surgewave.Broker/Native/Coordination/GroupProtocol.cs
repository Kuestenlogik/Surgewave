namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>A way of handing out partitions a member supports, with what it tells the assignor.</summary>
public record GroupProtocol(string Name, byte[] Metadata);
