namespace Kuestenlogik.Surgewave.Broker.Transactions;

/// <summary>Why a write was not added to a cross-topic transaction.</summary>
public enum CrossTopicWriteRefusal
{
    /// <summary>There is no transaction of that id: it ended, or never was.</summary>
    TransactionNotFound,

    /// <summary>The transaction holds as many writes as one may.</summary>
    TooManyWrites,

    /// <summary>A record without a key for a compacted topic (#329).</summary>
    RecordWithoutKey,

    /// <summary>A record that is larger than its topic takes (#303).</summary>
    RecordTooLarge,

    /// <summary>The transaction is being committed or has ended.</summary>
    NotOpen,
}

/// <summary>A write a cross-topic transaction does not take (#300). Nothing was added.</summary>
public sealed class CrossTopicWriteRefusedException(CrossTopicWriteRefusal refusal, string message) : InvalidOperationException(message)
{
    /// <summary>Why it was refused.</summary>
    public CrossTopicWriteRefusal Refusal { get; } = refusal;
}
