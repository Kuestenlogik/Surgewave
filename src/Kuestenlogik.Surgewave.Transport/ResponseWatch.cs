using System.Runtime.CompilerServices;

namespace Kuestenlogik.Surgewave.Transport;

/// <summary>
/// Notices a broker that is there and does not answer (#301). A connection counts as lost once something has waited
/// on it and nothing has arrived for the whole of <see cref="TransportOptions.ResponseTimeout"/>.
/// </summary>
/// <remarks>
/// <para>
/// Keep-alive notices a peer that is gone. A broker whose handler never returns, or whose process is stopped, keeps
/// its connection: the operating system answers the probes in its place.
/// </para>
/// <para>
/// A long wait for one answer is no sign of that. A fetch waits for records and a join for the other members of its
/// group, for as long as the request asked. So the broker is asked for a sign of life of its own, a
/// <see cref="Protocol.Native.SurgewaveOpCode.Ping"/>, once half of the time has passed: a broker that is working
/// answers it while the others wait. Whatever arrives counts, a part of a large answer included.
/// </para>
/// <para>
/// The time is counted in checks and not read from a clock: a machine that slept, or a process that was halted in a
/// debugger, does not find its connections lost when it goes on.
/// </para>
/// </remarks>
public sealed class ResponseWatch
{
    // The connection is looked at this often within the timeout, so a loss is noticed at most a quarter late.
    private const int Checks = 4;

    private readonly TimeSpan _timeout;
    private readonly TimeSpan _interval;
    private long _arrivals;

    /// <summary>A watch that takes a connection for lost after <paramref name="timeout"/>, or never if it is infinite.</summary>
    public ResponseWatch(TimeSpan timeout)
    {
        if (timeout != Timeout.InfiniteTimeSpan)
            ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.FromMilliseconds(Checks), nameof(timeout));

        _timeout = timeout;
        _interval = timeout / Checks;
    }

    /// <summary>Whether a connection is ever taken for lost.</summary>
    public bool IsEnabled => _timeout != Timeout.InfiniteTimeSpan;

    /// <summary>Fills <paramref name="buffer"/> from <paramref name="stream"/>; every part that arrives counts as a sign of life.</summary>
    /// <exception cref="EndOfStreamException">The stream ended first.</exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    public async ValueTask ReadExactlyAsync(Stream stream, Memory<byte> buffer, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(stream);

        while (!buffer.IsEmpty)
        {
            var read = await stream.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read == 0)
                throw new EndOfStreamException();

            Interlocked.Increment(ref _arrivals);
            buffer = buffer[read..];
        }
    }

    /// <summary>
    /// Watches a connection with a reader of its own until it is lost, which it then says to <paramref name="lost"/>,
    /// or until it is cancelled.
    /// </summary>
    /// <param name="isWaitedOn">Whether anything waits for the broker. A connection nothing waits on is never lost here.</param>
    /// <param name="ask">Asks the broker for a sign of life, without waiting for it.</param>
    /// <param name="lost">Called once, when the time is over.</param>
    /// <param name="cancellationToken">Ends the watch.</param>
    public async Task WatchAsync(Func<bool> isWaitedOn, Func<Task> ask, Action lost, CancellationToken cancellationToken)
    {
        if (!IsEnabled)
            return;

        var silence = new Silence(this);
        using var timer = new PeriodicTimer(_interval);
        try
        {
            while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
            {
                switch (silence.Check(isWaitedOn()))
                {
                    case Verdict.Ask:
                        await ask().ConfigureAwait(false);
                        break;
                    case Verdict.Lost:
                        lost();
                        return;
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The connection ended otherwise.
        }
    }

    /// <summary>
    /// Waits for <paramref name="answer"/> on a connection whose caller reads its answer itself.
    /// </summary>
    /// <returns>False if the connection was lost first; <paramref name="answer"/> is then still running.</returns>
    public async Task<bool> WaitForAsync(Task answer, Func<Task> ask)
    {
        if (!IsEnabled)
        {
            await answer.ConfigureAwait(false);
            return true;
        }

        var silence = new Silence(this);
        while (true)
        {
            try
            {
                await answer.WaitAsync(_interval).ConfigureAwait(false);
                return true;
            }
            catch (TimeoutException) when (!answer.IsCompleted)
            {
                switch (silence.Check(isWaitedOn: true))
                {
                    case Verdict.Ask:
                        await ask().ConfigureAwait(false);
                        break;
                    case Verdict.Lost:
                        return false;
                }
            }
        }
    }

    /// <summary>What a request that waited on the lost connection fails with.</summary>
    public IOException Describe(string host, int port)
        => new($"The connection to the broker at {host}:{port} was given up: the broker did not answer. Nothing arrived " +
               $"for {_timeout.TotalSeconds:0.###} s while its answer was waited for, not even to a ping.");

    private enum Verdict
    {
        Wait,
        Ask,
        Lost,
    }

    // How many checks in a row found something waiting and nothing arrived. The first may come right after the wait
    // began, so it takes one more than the timeout has.
    private sealed class Silence(ResponseWatch watch)
    {
        private long _seen = Interlocked.Read(ref watch._arrivals);
        private int _checks;

        public Verdict Check(bool isWaitedOn)
        {
            var arrivals = Interlocked.Read(ref watch._arrivals);
            if (arrivals != _seen || !isWaitedOn)
            {
                _seen = arrivals;
                _checks = 0;
                return Verdict.Wait;
            }

            _checks++;
            return _checks switch
            {
                > Checks => Verdict.Lost,
                (Checks / 2) + 1 => Verdict.Ask,
                _ => Verdict.Wait,
            };
        }
    }
}
