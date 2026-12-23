namespace Kuestenlogik.Surgewave.Protocol.Native.Serialization;

/// <summary>
/// Represents a void/unit result type for commands that return no value.
/// </summary>
public readonly struct Unit : IEquatable<Unit>
{
    /// <summary>
    /// The singleton unit value.
    /// </summary>
    public static readonly Unit Value = default;

    /// <inheritdoc/>
    public bool Equals(Unit other) => true;

    /// <inheritdoc/>
    public override bool Equals(object? obj) => obj is Unit;

    /// <inheritdoc/>
    public override int GetHashCode() => 0;

    /// <inheritdoc/>
    public override string ToString() => "()";

    /// <summary>Always true: there is only one value.</summary>
    public static bool operator ==(Unit left, Unit right) => true;

    /// <summary>Always false: there is only one value.</summary>
    public static bool operator !=(Unit left, Unit right) => false;
}
