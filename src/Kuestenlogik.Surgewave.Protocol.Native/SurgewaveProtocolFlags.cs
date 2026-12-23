namespace Kuestenlogik.Surgewave.Protocol.Native;

/// <summary>
/// Protocol flags for request/response
/// </summary>
[Flags]
public enum SurgewaveProtocolFlags : byte
{
    /// <summary>None of the others.</summary>
    None = 0,

    /// <summary>The payload is compressed.</summary>
    Compressed = 1 << 0,      // Payload is compressed (LZ4)

    /// <summary>The answer comes in several parts.</summary>
    Streaming = 1 << 1,       // Response will be streamed

    /// <summary>The request holds several operations.</summary>
    BatchRequest = 1 << 2,    // Request contains multiple operations

    /// <summary>The sender expects no answer.</summary>
    NoResponse = 1 << 3,      // Fire-and-forget, no response expected

    /// <summary>The last of several requests.</summary>
    LastInBatch = 1 << 4,     // Last message in a batch
}
