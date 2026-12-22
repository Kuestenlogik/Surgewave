namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// What a <see cref="SurgewaveOpCode.Produce"/> is answered after, as Kafka's <c>acks</c>: an INT16 behind the records of
/// the request. A request without it is answered once the leader has the records.
/// </summary>
public static class NativeAcks
{
    /// <summary>Once every in-sync replica has the records: they outlive the leader.</summary>
    public const short AllInSyncReplicas = -1;

    /// <summary>Once the partition's leader has them.</summary>
    public const short Leader = 1;
}
