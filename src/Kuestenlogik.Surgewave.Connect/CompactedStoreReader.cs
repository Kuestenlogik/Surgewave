using System.Text;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// Reads the one partition of a store topic from its start to the end it has when the read begins: the last value of
/// each key, without the keys whose last record is a tombstone (#282).
/// </summary>
/// <remarks>
/// The stores were read until a fetch came back empty, or for five seconds, and a read that failed counted as an empty
/// store: the worker "started fresh", without the connectors and pipelines that were there. The end is asked for now
/// and read up to, and a store that cannot be read is an error.
/// </remarks>
internal static class CompactedStoreReader
{
    // An election is over by then, and so is the start of a broker that has the partition.
    private static readonly TimeSpan LeaderWait = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Pause = TimeSpan.FromMilliseconds(200);

    public static async Task<Dictionary<string, string>> ReadAsync(
        SurgewaveNativeClient client, string topic, CancellationToken cancellationToken)
    {
        var giveUpAt = Environment.TickCount64 + (long)LeaderWait.TotalMilliseconds;
        while (true)
        {
            try
            {
                return await ReadOnceAsync(client, topic, cancellationToken).ConfigureAwait(false);
            }
            catch (ProtocolException ex) when (ex.ErrorCode == SurgewaveErrorCode.NotLeader && Environment.TickCount64 < giveUpAt)
            {
                await Task.Delay(Pause, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static async Task<Dictionary<string, string>> ReadOnceAsync(
        SurgewaveNativeClient client, string topic, CancellationToken cancellationToken)
    {
        var last = new Dictionary<string, string>(StringComparer.Ordinal);
        var end = await client.Messaging.GetLatestOffsetAsync(topic, 0, cancellationToken).ConfigureAwait(false);
        var offset = await client.Messaging.GetEarliestOffsetAsync(topic, 0, cancellationToken).ConfigureAwait(false);
        while (offset < end)
        {
            var result = await client.Messaging.ReceiveAsync(topic, 0, offset, maxWaitMs: 500, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            foreach (var message in result.Messages)
            {
                offset = message.Offset + 1;
                if (message.Key is not { Length: > 0 } key)
                    continue;

                // The native protocol has no null: a tombstone is a record without a value.
                if (message.Value is { Length: > 0 } value)
                    last[Encoding.UTF8.GetString(key)] = Encoding.UTF8.GetString(value);
                else
                    last.Remove(Encoding.UTF8.GetString(key));
            }

            // Past the last message where compaction took the records behind it.
            offset = Math.Max(offset, result.NextOffset);
        }

        return last;
    }
}
