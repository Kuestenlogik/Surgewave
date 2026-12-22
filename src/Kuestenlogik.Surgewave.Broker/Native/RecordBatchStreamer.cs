using System.Buffers;
using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Util;

namespace Kuestenlogik.Surgewave.Broker.Native;

/// <summary>
/// Streams stored Kafka RecordBatch-v2 bytes into a <see cref="BigEndianWriter"/> for the
/// native consume path (fetch). Split out of <c>RecordBatchSerializer</c> (#59 b4-tier2) so
/// the codec relocates to Core while these hot per-record writes keep the concrete writer —
/// no interface dispatch in the loop.
/// </summary>
internal static class RecordBatchStreamer
{
    /// <summary>
    /// Reads the record count out of a RecordBatch-v2 header without parsing any records, so the
    /// fetch/push paths can size their writer up front (#83). Returns 0 for truncated batches,
    /// mirroring <see cref="StreamBatchRawToWriter"/>'s 61-byte guard.
    /// </summary>
    /// <remarks>
    /// The count is producer-controlled: Kafka-compat produce stores client batches verbatim, so a
    /// corrupt or hostile batch can claim any int32. It is clamped to what the remaining bytes can
    /// physically hold (7 bytes is the smallest possible record) — an unclamped value would
    /// overflow the capacity estimate and throw out of the caller's per-batch try/catch, killing
    /// the connection instead of skipping the one bad batch.
    /// </remarks>
    public static int PeekRecordCount(ReadOnlySpan<byte> recordBatch)
    {
        if (recordBatch.Length < 61)
        {
            return 0;
        }

        const int MinRecordBytes = 7;
        var count = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(57, 4));
        return Math.Clamp(count, 0, (recordBatch.Length - 61) / MinRecordBytes);
    }

    /// <summary>
    /// The offset after a batch's last record, as its header gives it: a batch whose records are not all there any
    /// more (compaction) or are not handed out (a transaction marker) is still passed as a whole.
    /// </summary>
    public static long NextOffset(ReadOnlySpan<byte> recordBatch) =>
        BinaryPrimitives.ReadInt64BigEndian(recordBatch)
        + BinaryPrimitives.ReadInt32BigEndian(recordBatch[KafkaConstants.RecordBatch.LastOffsetDeltaOffset..]) + 1;

    /// <summary>
    /// Writes the records of a batch as the native wire has them. Returns the number of records written.
    /// </summary>
    public static int StreamBatchRawToWriter(ReadOnlySpan<byte> recordBatch, BigEndianWriter writer)
    {
        if (recordBatch.Length < KafkaConstants.RecordBatch.HeaderSize)
        {
            return 0;
        }

        var baseOffset = BinaryPrimitives.ReadInt64BigEndian(recordBatch);
        var batchLength = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(8, 4));
        var attributes = BinaryPrimitives.ReadInt16BigEndian(recordBatch.Slice(21, 2));
        var timestamps = RecordTimestamps.Of(recordBatch);
        var recordCount = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(57, 4));
        var compressionType = attributes & KafkaConstants.Compression.Mask;

        var headerSizeAfterLength = KafkaConstants.RecordBatch.HeaderSize -
                                     KafkaConstants.RecordBatch.BaseOffsetSize -
                                     KafkaConstants.RecordBatch.LengthSize;
        var records = recordBatch.Slice(KafkaConstants.RecordBatch.HeaderSize, batchLength - headerSizeAfterLength);

        if (compressionType == KafkaConstants.Compression.None)
        {
            return StreamRecords(records, writer, recordCount, baseOffset, timestamps);
        }

        // DecompressPooled's contract: if IsPooled, the CALLER must return the buffer to the pool — the streamed
        // records are fully copied into the writer below, so the buffer's lifetime ends when this method returns
        // (#74: this rent used to leak on every compressed batch).
        var (buffer, length, isPooled) = CompressionCodec.DecompressPooled(records, compressionType);
        try
        {
            return StreamRecords(buffer.AsSpan(0, length), writer, recordCount, baseOffset, timestamps);
        }
        finally
        {
            if (isPooled)
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
    }

    private static int StreamRecords(
        ReadOnlySpan<byte> recordsSpan, BigEndianWriter writer, int recordCount, long baseOffset, RecordTimestamps timestamps)
    {
        var recordsPos = 0;

        // Stream records directly to writer
        for (int i = 0; i < recordCount; i++)
        {
            // Read record length (zigzag varint)
            VarintCodec.ReadVarInt(recordsSpan, ref recordsPos);

            recordsPos++; // Skip record attributes

            // timestampDelta
            var timestampDeltaRaw = VarintCodec.ReadVarLong(recordsSpan, ref recordsPos);
            var timestampDelta = ZigZag.Decode((ulong)timestampDeltaRaw);

            // offsetDelta
            var offsetDeltaRaw = VarintCodec.ReadVarInt(recordsSpan, ref recordsPos);
            var offsetDelta = ZigZag.Decode((uint)offsetDeltaRaw);

            // keyLength
            var keyLengthRaw = VarintCodec.ReadVarInt(recordsSpan, ref recordsPos);
            var keyLength = ZigZag.Decode((uint)keyLengthRaw);

            // Write offset + timestamp
            writer.Write(baseOffset + offsetDelta);
            writer.Write(timestamps.At(timestampDelta));

            // Write key
            if (keyLength <= 0)
            {
                writer.Write(-1);
            }
            else
            {
                writer.Write(keyLength);
                writer.Write(recordsSpan.Slice(recordsPos, keyLength));
                recordsPos += keyLength;
            }

            // valueLength
            var valueLengthRaw = VarintCodec.ReadVarInt(recordsSpan, ref recordsPos);
            var valueLength = ZigZag.Decode((uint)valueLengthRaw);

            // Write value
            writer.Write(valueLength);
            if (valueLength > 0)
            {
                writer.Write(recordsSpan.Slice(recordsPos, valueLength));
                recordsPos += valueLength;
            }

            // Translate the Kafka-style headers back into the native wire
            // block (int32 count + int32-prefixed entries) so the client can
            // decode them with NativeMessageHeaderCodec. Kafka v2 header
            // lengths are zigzag-signed varints, the native block is
            // int32 big-endian (decoder-friendly).
            var headerCount = ZigZag.Decode((uint)VarintCodec.ReadVarInt(recordsSpan, ref recordsPos));
            writer.Write(headerCount);
            for (int h = 0; h < headerCount; h++)
            {
                var headerKeyLen = ZigZag.Decode((uint)VarintCodec.ReadVarInt(recordsSpan, ref recordsPos));
                writer.Write(headerKeyLen);
                if (headerKeyLen > 0)
                {
                    writer.Write(recordsSpan.Slice(recordsPos, headerKeyLen));
                    recordsPos += headerKeyLen;
                }
                var headerValueLen = ZigZag.Decode((uint)VarintCodec.ReadVarInt(recordsSpan, ref recordsPos));
                writer.Write(headerValueLen);
                if (headerValueLen > 0)
                {
                    writer.Write(recordsSpan.Slice(recordsPos, headerValueLen));
                    recordsPos += headerValueLen;
                }
            }
        }

        return recordCount;
    }
}