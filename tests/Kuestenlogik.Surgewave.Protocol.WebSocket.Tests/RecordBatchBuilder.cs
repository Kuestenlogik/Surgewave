using System.Text;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Microsoft.Extensions.Logging.Abstractions;

namespace Kuestenlogik.Surgewave.Protocol.WebSocket.Tests;

/// <summary>
/// Builds record batches as the broker writes them, for the tests that put records into a log and read them over a
/// WebSocket.
/// </summary>
internal static class RecordBatchBuilder
{
    private static readonly RecordBatchSerializer Serializer = new(NullLogger<RecordBatchSerializer>.Instance);

    /// <summary>A batch of one record without a key, whose value is <paramref name="value"/>.</summary>
    public static byte[] BuildAsciiRecordBatch(string value) => Build((null, value));

    /// <summary>A batch of the given records, in order.</summary>
    public static byte[] Build(params (string? Key, string Value)[] records) =>
        Serializer.SerializeMessages(
        [
            .. records.Select(record => new Message
            {
                Offset = 0,
                Timestamp = 1_700_000_000_000,
                Key = record.Key is null ? ReadOnlyMemory<byte>.Empty : Encoding.UTF8.GetBytes(record.Key),
                Value = Encoding.UTF8.GetBytes(record.Value),
                Headers = ReadOnlyMemory<byte>.Empty,
            }),
        ]);
}
