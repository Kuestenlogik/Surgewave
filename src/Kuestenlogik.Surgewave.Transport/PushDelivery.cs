using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Transport;

/// <summary>
/// Hands a frame the broker pushed to the handler registered for its op code. Shared by the transports.
/// </summary>
/// <remarks>
/// The handler is called by the reader, frame after frame, so it sees them in the order the broker sent them and has
/// all of them before the connection's end is said (#301). Each frame used to be a task of its own, sixteen at a
/// time: two frames of one subscription could overtake each other, and the last ones arrived after the end. In
/// return a handler must not block; what it cannot do at once it does in the task it returns, which is not waited
/// for. A handler that fails does not take the connection with it.
/// </remarks>
public static class PushDelivery
{
    /// <summary>Calls the handler for the frame's op code; a frame nobody has a handler for is dropped.</summary>
    public static void Deliver(
        ConcurrentDictionary<SurgewaveOpCode, Func<SurgewaveResponseHeader, ReadOnlyMemory<byte>, Task>> handlers,
        SurgewaveResponseHeader header,
        ReadOnlyMemory<byte> payload)
    {
        ArgumentNullException.ThrowIfNull(handlers);
        if (!handlers.TryGetValue(header.OpCode, out var handler))
            return;

        try
        {
            _ = handler(header, payload).ContinueWith(
                static failed => _ = failed.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            System.Diagnostics.Debug.WriteLine($"Push handler for {header.OpCode} failed: {ex.Message}");
        }
    }
}
