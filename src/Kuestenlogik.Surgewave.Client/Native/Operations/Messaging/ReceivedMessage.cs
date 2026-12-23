using System.Text;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>
/// A received message.
/// </summary>
public record ReceivedMessage(
    long Offset,
    long Timestamp,
    byte[]? Key,
    byte[] Value,
    IReadOnlyDictionary<string, byte[]>? Headers = null)
{
    /// <summary>The key as UTF-8 text, or <c>null</c> if the message has none.</summary>
    public string? KeyString => Key != null ? Encoding.UTF8.GetString(Key) : null;

    /// <summary>The value as UTF-8 text.</summary>
    public string ValueString => Encoding.UTF8.GetString(Value);
}
