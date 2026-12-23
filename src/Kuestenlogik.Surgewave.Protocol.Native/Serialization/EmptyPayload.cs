using Kuestenlogik.Surgewave.Protocol.Native.Payloads;

namespace Kuestenlogik.Surgewave.Protocol.Native.Serialization;

/// <summary>
/// Empty payload for operations that don't require request or response data.
/// </summary>
public readonly record struct EmptyPayload : ISerializablePayload<EmptyPayload>
{
    /// <summary>
    /// Singleton instance.
    /// </summary>
    public static readonly EmptyPayload Instance = new();

    /// <inheritdoc/>
    public static EmptyPayload Read(ref SurgewavePayloadReader reader) => Instance;

    /// <inheritdoc/>
    public void Write(ref SurgewavePayloadWriter writer) { }

    /// <inheritdoc/>
    public void WriteTo(IPayloadWriter writer) { }

    /// <inheritdoc/>
    public int EstimateSize() => 0;
}
