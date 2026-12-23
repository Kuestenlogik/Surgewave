namespace Kuestenlogik.Surgewave.Streams.EventTime;

/// <summary>
/// Represents a watermark - a timestamp that indicates no events with a timestamp
/// less than or equal to the watermark will arrive after it.
/// </summary>
public readonly struct Watermark : IEquatable<Watermark>, IComparable<Watermark>
{
    /// <summary>
    /// Special watermark indicating no watermark has been set.
    /// </summary>
    public static readonly Watermark None = new(long.MinValue);

    /// <summary>
    /// Special watermark indicating the end of time (no more events expected).
    /// </summary>
    public static readonly Watermark Max = new(long.MaxValue);

    /// <summary>
    /// The timestamp of this watermark in milliseconds since epoch.
    /// </summary>
    public long Timestamp { get; }

    /// <summary>Creates a watermark at a time in Unix milliseconds.</summary>
    public Watermark(long timestamp)
    {
        Timestamp = timestamp;
    }

    /// <summary>A watermark at a time in Unix milliseconds.</summary>
    public static Watermark FromTimestamp(long timestamp) => new(timestamp);

    /// <summary>A watermark at a time.</summary>
    public static Watermark FromDateTime(DateTimeOffset dateTime) => new(dateTime.ToUnixTimeMilliseconds());

    /// <summary>Whether no time has been reached yet.</summary>
    public bool IsNone => Timestamp == long.MinValue;

    /// <summary>Whether nothing more will come.</summary>
    public bool IsMax => Timestamp == long.MaxValue;

    /// <inheritdoc/>
    public int CompareTo(Watermark other) => Timestamp.CompareTo(other.Timestamp);

    /// <inheritdoc/>
    public bool Equals(Watermark other) => Timestamp == other.Timestamp;

    /// <inheritdoc/>
    public override bool Equals(object? obj) => obj is Watermark other && Equals(other);

    /// <inheritdoc/>
    public override int GetHashCode() => Timestamp.GetHashCode();

    /// <inheritdoc/>
    public override string ToString() => IsNone ? "Watermark.None" : IsMax ? "Watermark.Max" : $"Watermark({Timestamp})";

    /// <summary>Whether both are at the same time.</summary>
    public static bool operator ==(Watermark left, Watermark right) => left.Equals(right);

    /// <summary>Whether they are at different times.</summary>
    public static bool operator !=(Watermark left, Watermark right) => !left.Equals(right);

    /// <summary>Whether the left one is earlier.</summary>
    public static bool operator <(Watermark left, Watermark right) => left.Timestamp < right.Timestamp;

    /// <summary>Whether the left one is later.</summary>
    public static bool operator >(Watermark left, Watermark right) => left.Timestamp > right.Timestamp;

    /// <summary>Whether the left one is earlier or at the same time.</summary>
    public static bool operator <=(Watermark left, Watermark right) => left.Timestamp <= right.Timestamp;

    /// <summary>Whether the left one is later or at the same time.</summary>
    public static bool operator >=(Watermark left, Watermark right) => left.Timestamp >= right.Timestamp;
}
