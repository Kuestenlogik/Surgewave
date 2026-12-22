namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>
/// Result of a receive operation.
/// </summary>
public record ReceiveResult(long HighWatermark, List<ReceivedMessage> Messages)
{
    /// <summary>
    /// The offset to receive from next. It can be past the last message by more than one, and past the offset asked for
    /// without any message: transaction markers, records of aborted transactions (for
    /// <see cref="Consumer.IsolationLevel.ReadCommitted"/>) and records that compaction removed have offsets as well.
    /// -1 from a broker that does not report it.
    /// </summary>
    public long NextOffset { get; init; } = -1;
}
