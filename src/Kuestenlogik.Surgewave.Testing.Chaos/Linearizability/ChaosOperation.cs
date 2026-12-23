namespace Kuestenlogik.Surgewave.Testing.Chaos.Linearizability;

/// <summary>
/// One event in a <see cref="History"/>. A Jepsen-style recording splits each client
/// call into <b>invoke</b> (call entered) and <b>ok</b> / <b>fail</b> (call returned),
/// so the checker can reason about requests whose outcome is unknown because of
/// a mid-call fault (timeout, broker crash). The <see cref="ClientId"/> disambiguates
/// concurrent calls from different clients in a multi-threaded history.
/// </summary>
public abstract record ChaosOperation
{
    /// <summary>Logical client id — each producer/consumer thread uses its own.</summary>
    public required int ClientId { get; init; }

    /// <summary>Monotonically increasing timestamp at the moment the operation was recorded.</summary>
    public required DateTimeOffset Timestamp { get; init; }
}

/// <summary>A producer began sending a record and is awaiting acknowledgement.</summary>
public sealed record ProduceInvoke : ChaosOperation
{
    /// <summary>The topic the record is sent to.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition the record is sent to.</summary>
    public required int Partition { get; init; }

    /// <summary>The value of the record.</summary>
    public required byte[] Value { get; init; }
}

/// <summary>A previously-invoked produce was acknowledged with a committed offset.</summary>
public sealed record ProduceOk : ChaosOperation
{
    /// <summary>The topic the record was written to.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition the record was written to.</summary>
    public required int Partition { get; init; }

    /// <summary>The offset the broker acknowledged.</summary>
    public required long Offset { get; init; }

    /// <summary>The value of the record.</summary>
    public required byte[] Value { get; init; }
}

/// <summary>
/// A previously-invoked produce failed with a non-success status (timeout, broker
/// rejected, connection dropped). The checker treats the outcome as unknown — the
/// record may or may not have reached the log.
/// </summary>
public sealed record ProduceFail : ChaosOperation
{
    /// <summary>The topic the record was sent to.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition the record was sent to.</summary>
    public required int Partition { get; init; }

    /// <summary>The value of the record.</summary>
    public required byte[] Value { get; init; }

    /// <summary>Why the record was not acknowledged.</summary>
    public required string Reason { get; init; }
}

/// <summary>A consumer began polling from <see cref="FromOffset"/>.</summary>
public sealed record ConsumeInvoke : ChaosOperation
{
    /// <summary>The topic that is read.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition that is read.</summary>
    public required int Partition { get; init; }

    /// <summary>The offset the read starts from.</summary>
    public required long FromOffset { get; init; }
}

/// <summary>A consume call returned a single record at a specific offset.</summary>
public sealed record ConsumeOk : ChaosOperation
{
    /// <summary>The topic that was read.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition that was read.</summary>
    public required int Partition { get; init; }

    /// <summary>The offset of the record that was read.</summary>
    public required long Offset { get; init; }

    /// <summary>The value of the record that was read.</summary>
    public required byte[] Value { get; init; }
}

/// <summary>A consume call failed (timeout, error, broker down).</summary>
public sealed record ConsumeFail : ChaosOperation
{
    /// <summary>The topic that should have been read.</summary>
    public required string Topic { get; init; }

    /// <summary>The partition that should have been read.</summary>
    public required int Partition { get; init; }

    /// <summary>The offset the read started from.</summary>
    public required long FromOffset { get; init; }

    /// <summary>Why the read failed.</summary>
    public required string Reason { get; init; }
}
