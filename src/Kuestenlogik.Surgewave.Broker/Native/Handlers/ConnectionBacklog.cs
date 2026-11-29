using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Broker.Native.Handlers;

/// <summary>
/// What a connection has read and not yet begun to carry out, as far as a request that waits has to know it: whether
/// a request that is not a fetch is waiting behind it (#308).
/// </summary>
/// <remarks>
/// <para>
/// A connection's requests are carried out one after another, in the order they were read. A fetch that finds no
/// data waits for some, for as long as the client asked for, and everything read behind it waited with it: a
/// consumer that cancelled its fetch and sent its last commit got that commit answered when the fetch's wait was
/// over, up to five seconds later, and a host that stops several consumers one after another needed half a minute
/// to end. The client cannot take the fetch back; the broker can stop waiting for it. A fetch waits for data or for
/// such a request, whichever comes first, and is then answered with what there is.
/// </para>
/// <para>
/// Only a request that is not a fetch ends the wait. Fetches behind a fetch are what a client with several
/// partitions on one connection sends, each of them willing to wait; ending one for the next would turn their waits
/// into a loop of empty answers. They are carried out in turn, as before.
/// </para>
/// </remarks>
internal sealed class ConnectionBacklog
{
    private readonly Lock _lock = new();
    private int _waiting;
    private bool _stopped;
    private TaskCompletionSource? _arrival;

    /// <summary>A request was read off the connection and waits to be carried out.</summary>
    public void Arrived(SurgewaveOpCode opCode)
    {
        if (opCode == SurgewaveOpCode.Fetch)
            return;

        TaskCompletionSource? arrival;
        lock (_lock)
        {
            _waiting++;
            arrival = _arrival;
            _arrival = null;
        }

        arrival?.TrySetResult();
    }

    /// <summary>
    /// The connection takes no further request: the broker stops (#256). Whatever waits is to stop waiting, as for
    /// a request behind it, so that it is answered and the connection can end.
    /// </summary>
    public void StopWaiting()
    {
        TaskCompletionSource? arrival;
        lock (_lock)
        {
            _stopped = true;
            arrival = _arrival;
            _arrival = null;
        }

        arrival?.TrySetResult();
    }

    /// <summary>A request that had arrived is now being carried out.</summary>
    public void Taken(SurgewaveOpCode opCode)
    {
        if (opCode == SurgewaveOpCode.Fetch)
            return;

        lock (_lock)
        {
            _waiting--;
        }
    }

    /// <summary>
    /// Completes when a request that is not a fetch waits to be carried out: at once if one does already. Cancelled
    /// with <paramref name="cancellationToken"/>.
    /// </summary>
    public Task AnotherRequestWaitsAsync(CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            if (_waiting > 0 || _stopped)
                return Task.CompletedTask;

            _arrival ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _arrival.Task.WaitAsync(cancellationToken);
        }
    }
}
