using System.Net.WebSockets;
using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Protocol.WebSocket;

/// <summary>
/// Sends to one client, one message at a time: the topics it follows and the answers to what it sends each have a loop
/// of their own, and a web socket takes one send at once.
/// </summary>
/// <param name="socket">The client's web socket.</param>
/// <param name="clientGone">
/// Cancelled when the client is gone. What ends one subscription alone does not cancel a send: that aborts the socket.
/// </param>
internal sealed class WebSocketSender(System.Net.WebSockets.WebSocket socket, CancellationToken clientGone) : IDisposable
{
    private readonly SemaphoreSlim _sending = new(1, 1);

    /// <summary>One record of the log as one message: its own offset, key, headers and timestamp, and its value as text (#333).</summary>
    public Task SendRecordAsync(string topic, int partition, Message record) =>
        SendAsync(
            WebSocketMessageSerializer.SerializeConsumeMessage(new WebSocketConsumeMessage
            {
                Topic = topic,
                Partition = partition,
                Offset = record.Offset,
                Key = record.Key.IsEmpty ? null : Encoding.UTF8.GetString(record.Key.Span),
                Value = Encoding.UTF8.GetString(record.Value.Span),
                Headers = HeadersOf(record),
                Timestamp = record.Timestamp,
            }));

    /// <summary>Tells the client what went wrong, if it is there still.</summary>
    public Task SendErrorAsync(string error, string message) =>
        socket.State == WebSocketState.Open
            ? SendAsync(
                WebSocketMessageSerializer.SerializeErrorMessage(new WebSocketErrorMessage { Error = error, Message = message }))
            : Task.CompletedTask;

    /// <inheritdoc />
    public void Dispose() => _sending.Dispose();

    private static Dictionary<string, string>? HeadersOf(Message record)
    {
        if (record.Headers.IsEmpty)
            return null;
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (name, value) in RecordHeaders.Decode(record.Headers))
            headers[name] = Encoding.UTF8.GetString(value.Span);
        return headers;
    }

    private async Task SendAsync(byte[] json)
    {
        await _sending.WaitAsync(clientGone).ConfigureAwait(false);
        try
        {
            await socket.SendAsync(json, WebSocketMessageType.Text, endOfMessage: true, clientGone).ConfigureAwait(false);
        }
        finally
        {
            _sending.Release();
        }
    }
}
