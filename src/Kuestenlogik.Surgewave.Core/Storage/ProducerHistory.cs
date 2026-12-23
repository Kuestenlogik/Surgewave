using System.Buffers.Binary;
using System.Globalization;
using System.Text;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// What the batches of a partition tell about their producers: the last batches of each, by which one that is sent again
/// is told, and which transactions are open and which were aborted.
/// </summary>
/// <remarks>
/// It is the log's own, noted with each batch that is written or copied. So a broker that takes over as the leader knows
/// what the one before it knew, and so does one that starts again: what it held in memory alone, a producer that repeated a
/// batch wrote it twice, and a consumer with <c>read_committed</c> read the records of aborted transactions.
/// </remarks>
public sealed class ProducerHistory
{
    /// <summary>How many batches of a producer are known again, which is how many it may have on their way (Kafka's number too).</summary>
    private const int RememberedBatches = 5;

    private const string FormatVersion = "1";

    private static readonly long ProducerExpiryMs = (long)TimeSpan.FromDays(1).TotalMilliseconds;

    private readonly Lock _gate = new();
    private readonly Dictionary<long, Producer> _producers = [];

    // The offset of the first batch of each producer's open transaction.
    private readonly Dictionary<long, long> _open = [];
    private readonly Dictionary<long, List<Ended>> _aborted = [];

    // Ended by a marker that the replicas may not have yet: until they do, a new leader may find the transaction open.
    private readonly List<Ended> _ended = [];
    private long _end;

    /// <summary>The offset behind the last batch that was noted.</summary>
    internal long End => Volatile.Read(ref _end);

    /// <summary>
    /// The offset of the first record of a transaction that is open still, or <paramref name="highWatermark"/> where none is
    /// before that.
    /// </summary>
    public long LastStableOffset(long highWatermark)
    {
        lock (_gate)
        {
            var stable = highWatermark;
            foreach (var first in _open.Values)
                stable = Math.Min(stable, first);
            foreach (var ended in _ended)
            {
                if (ended.MarkerOffset >= highWatermark)
                    stable = Math.Min(stable, ended.FirstOffset);
            }

            return stable;
        }
    }

    /// <summary>Whether the producer has a transaction open in the partition.</summary>
    public bool HasOpenTransaction(long producerId)
    {
        lock (_gate)
            return _open.ContainsKey(producerId);
    }

    /// <summary>Whether the producer's batch at <paramref name="baseOffset"/> belongs to an aborted transaction.</summary>
    public bool IsAborted(long producerId, long baseOffset)
    {
        lock (_gate)
        {
            return _aborted.TryGetValue(producerId, out var transactions)
                && transactions.Exists(t => baseOffset >= t.FirstOffset && baseOffset < t.MarkerOffset);
        }
    }

    /// <summary>How a batch that is about to be written follows on those of its producer.</summary>
    /// <param name="producerId">The id of the producer.</param>
    /// <param name="epoch">The epoch of the producer.</param>
    /// <param name="firstSequence">The sequence number of the first record.</param>
    /// <param name="lastOffsetDelta">The offset of the last record, relative to the first.</param>
    public ProducerSequence Check(long producerId, short epoch, int firstSequence, int lastOffsetDelta)
    {
        lock (_gate)
        {
            if (!_producers.TryGetValue(producerId, out var producer))
                return new(ProducerSequenceState.Unknown);
            if (epoch < producer.Epoch)
                return new(ProducerSequenceState.Fenced);
            if (epoch > producer.Epoch)
                return new(firstSequence == 0 ? ProducerSequenceState.Next : ProducerSequenceState.OutOfOrder);
            if (producer.Count == 0)
                return new(ProducerSequenceState.Unknown);

            var lastSequence = LastSequenceOf(firstSequence, lastOffsetDelta);
            for (var i = 0; i < producer.Count; i++)
            {
                if (producer.Batches[i].FirstSequence == firstSequence && producer.Batches[i].LastSequence == lastSequence)
                    return new(ProducerSequenceState.Duplicate, producer.Batches[i].BaseOffset);
            }

            // The producer numbers records, not batches.
            return new(firstSequence == ((producer.Latest.LastSequence + 1) & int.MaxValue)
                ? ProducerSequenceState.Next
                : ProducerSequenceState.OutOfOrder);
        }
    }

    /// <summary>The producers that wrote to the partition within the last day, or have a transaction open.</summary>
    public IReadOnlyList<PartitionProducer> Producers()
    {
        lock (_gate)
        {
            return [.. _producers.Select(p => new PartitionProducer(
                p.Key, p.Value.Epoch, p.Value.Count == 0 ? KafkaConstants.Producer.NoSequence : p.Value.Latest.LastSequence,
                p.Value.LastTimestamp, _open.TryGetValue(p.Key, out var first) ? first : -1))];
        }
    }

    /// <summary>Notes a batch that is in the log now. Its beginning is enough, up to the key of a transaction marker.</summary>
    internal void Note(ReadOnlySpan<byte> batch, long baseOffset, long timestamp, long highWatermark)
    {
        var lastOffsetDelta = BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.LastOffsetDeltaOffset..]);
        var producerId = BinaryPrimitives.ReadInt64BigEndian(batch[KafkaConstants.RecordBatch.ProducerIdOffset..]);
        if (producerId < 0)
        {
            Volatile.Write(ref _end, baseOffset + lastOffsetDelta + 1);
            return;
        }

        var epoch = BinaryPrimitives.ReadInt16BigEndian(batch[KafkaConstants.RecordBatch.ProducerEpochOffset..]);
        var attributes = BinaryPrimitives.ReadInt16BigEndian(batch[KafkaConstants.RecordBatch.AttributesOffset..]);
        lock (_gate)
        {
            // With the batch, for what is saved meanwhile: it says up to where it is complete.
            Volatile.Write(ref _end, baseOffset + lastOffsetDelta + 1);
            if (!_producers.TryGetValue(producerId, out var producer))
                _producers[producerId] = producer = new Producer { Epoch = epoch };
            producer.LastTimestamp = timestamp;
            if (epoch > producer.Epoch)
            {
                producer.Epoch = epoch;
                producer.Count = 0;
            }

            if (KafkaConstants.Attributes.IsControlBatch(attributes))
            {
                EndTransaction(producerId, baseOffset, isAborted: IsAbortMarker(batch), highWatermark);
                return;
            }

            var firstSequence = BinaryPrimitives.ReadInt32BigEndian(batch[KafkaConstants.RecordBatch.BaseSequenceOffset..]);
            if (firstSequence >= 0 && epoch == producer.Epoch)
                producer.Remember(new(firstSequence, LastSequenceOf(firstSequence, lastOffsetDelta), baseOffset));
            if (KafkaConstants.Attributes.IsTransactional(attributes))
                _open.TryAdd(producerId, baseOffset);
        }
    }

    /// <summary>Forgets all of it: the log it is about begins anew at <paramref name="offset"/>.</summary>
    internal void Clear(long offset)
    {
        lock (_gate)
        {
            _producers.Clear();
            _open.Clear();
            _aborted.Clear();
            _ended.Clear();
            Volatile.Write(ref _end, offset);
        }
    }

    /// <summary>
    /// Forgets what the batches at <paramref name="offset"/> and behind it told, which are dropped from the log. A
    /// transaction whose end was among them is open again.
    /// </summary>
    internal void CutAt(long offset)
    {
        lock (_gate)
        {
            foreach (var producerId in _open.Where(o => o.Value >= offset).Select(o => o.Key).ToList())
                _open.Remove(producerId);
            foreach (var ended in _ended.Where(e => e.MarkerOffset >= offset && e.FirstOffset < offset))
                _open[ended.ProducerId] = ended.FirstOffset;
            _ended.RemoveAll(e => e.MarkerOffset >= offset);
            foreach (var transactions in _aborted.Values)
                transactions.RemoveAll(t => t.MarkerOffset >= offset);
            foreach (var producer in _producers.Values)
                producer.CutAt(offset);
            Volatile.Write(ref _end, Math.Min(_end, offset));
        }
    }

    /// <summary>
    /// Forgets the transactions that were open before <paramref name="timestamp"/>. For a log whose beginning was not read:
    /// nobody is left to end them, and consumers would wait for good. The producers count as seen <paramref name="now"/>.
    /// </summary>
    internal void ForgetOpenBefore(long timestamp, long now)
    {
        lock (_gate)
        {
            foreach (var producerId in _open.Keys.Where(id => _producers[id].LastTimestamp < timestamp).ToList())
                _open.Remove(producerId);
            foreach (var producer in _producers.Values)
                producer.LastTimestamp = now;
        }
    }

    /// <summary>
    /// Forgets what is of no more use: producers that wrote nothing for a day, and aborted transactions whose records are
    /// deleted.
    /// </summary>
    internal void Prune(long logStartOffset, long now)
    {
        lock (_gate)
        {
            foreach (var producerId in _producers.Keys.Where(id => now - _producers[id].LastTimestamp > ProducerExpiryMs && !_open.ContainsKey(id)).ToList())
                _producers.Remove(producerId);
            foreach (var (producerId, transactions) in _aborted.ToList())
            {
                transactions.RemoveAll(t => t.MarkerOffset < logStartOffset);
                if (transactions.Count == 0)
                    _aborted.Remove(producerId);
            }
        }
    }

    /// <summary>Writes what is known to a file.</summary>
    internal void Save(string path)
    {
        var text = new StringBuilder();
        lock (_gate)
        {
            Line(text, FormatVersion, End);
            foreach (var (producerId, producer) in _producers)
            {
                text.Append(CultureInfo.InvariantCulture, $"producer {producerId} {producer.Epoch} {producer.LastTimestamp}");
                for (var i = 0; i < producer.Count; i++)
                    text.Append(CultureInfo.InvariantCulture, $" {producer.Batches[i].FirstSequence} {producer.Batches[i].LastSequence} {producer.Batches[i].BaseOffset}");
                text.Append('\n');
            }

            foreach (var (producerId, first) in _open)
                Line(text, "open", producerId, first);
            foreach (var (producerId, transactions) in _aborted)
                transactions.ForEach(t => Line(text, "aborted", producerId, t.FirstOffset, t.MarkerOffset));
            foreach (var ended in _ended)
                Line(text, "ended", ended.ProducerId, ended.FirstOffset, ended.MarkerOffset);
            Line(text, "end");
        }

        File.WriteAllText(path + ".tmp", text.ToString());
        File.Move(path + ".tmp", path, overwrite: true);
    }

    /// <summary>
    /// Reads what <see cref="Save"/> wrote. False, and nothing is known, where there is no such file or it is incomplete.
    /// What it tells about batches past <paramref name="logEndOffset"/>, which the log lost, is left out.
    /// </summary>
    internal bool TryLoad(string path, long logEndOffset)
    {
        Clear(0);
        if (!File.Exists(path))
            return false;

        lock (_gate)
        {
            try
            {
                if (Read(File.ReadAllLines(path)))
                {
                    CutAt(logEndOffset);
                    return true;
                }
            }
            catch (Exception ex) when (ex is FormatException or OverflowException or IndexOutOfRangeException)
            {
                // Read from the log then.
            }
        }

        Clear(0);
        return false;
    }

    private bool Read(string[] lines)
    {
        if (lines.Length < 2 || lines[^1] != "end" || !lines[0].StartsWith(FormatVersion + " ", StringComparison.Ordinal))
            return false;

        Volatile.Write(ref _end, long.Parse(lines[0].AsSpan(FormatVersion.Length + 1), CultureInfo.InvariantCulture));
        foreach (var line in lines.AsSpan(1, lines.Length - 2))
        {
            var words = line.Split(' ');
            var numbers = Array.ConvertAll(words[1..], word => long.Parse(word, CultureInfo.InvariantCulture));
            switch (words[0])
            {
                case "producer":
                    var producer = new Producer { Epoch = checked((short)numbers[1]), LastTimestamp = numbers[2] };
                    for (var i = 3; i < numbers.Length; i += 3)
                        producer.Remember(new(checked((int)numbers[i]), checked((int)numbers[i + 1]), numbers[i + 2]));
                    _producers[numbers[0]] = producer;
                    break;
                case "open":
                    _open[numbers[0]] = numbers[1];
                    break;
                case "aborted":
                    AddAborted(new(numbers[0], numbers[1], numbers[2]));
                    break;
                case "ended":
                    _ended.Add(new(numbers[0], numbers[1], numbers[2]));
                    break;
                default:
                    return false;
            }
        }

        return _open.Keys.All(_producers.ContainsKey);
    }

    private static void Line(StringBuilder text, string what, params ReadOnlySpan<long> numbers)
    {
        text.Append(what);
        foreach (var number in numbers)
            text.Append(' ').Append(number.ToString(CultureInfo.InvariantCulture));
        text.Append('\n');
    }

    // A producer that wrote nothing here in its transaction has nothing to hide, and nothing to wait for.
    private void EndTransaction(long producerId, long markerOffset, bool isAborted, long highWatermark)
    {
        if (!_open.Remove(producerId, out var first))
            return;

        var ended = new Ended(producerId, first, markerOffset);
        if (isAborted)
            AddAborted(ended);
        _ended.RemoveAll(e => e.MarkerOffset < highWatermark);
        _ended.Add(ended);
    }

    private void AddAborted(Ended transaction)
    {
        if (!_aborted.TryGetValue(transaction.ProducerId, out var transactions))
            _aborted[transaction.ProducerId] = transactions = [];
        transactions.Add(transaction);
    }

    private static int LastSequenceOf(int firstSequence, int lastOffsetDelta) => (firstSequence + Math.Max(lastOffsetDelta, 0)) & int.MaxValue;

    // The key of the marker's one record: behind its length, attributes, time and offset, and the key's own length, of
    // which each is one byte in a record this short.
    private static bool IsAbortMarker(ReadOnlySpan<byte> batch)
    {
        const int keyOffset = KafkaConstants.RecordBatch.HeaderSize + 5;
        return batch.Length >= keyOffset + 4 && TransactionalBatches.IsCommitMarker(batch[keyOffset..]) == false;
    }

    private readonly record struct Ended(long ProducerId, long FirstOffset, long MarkerOffset);

    private readonly record struct WrittenBatch(int FirstSequence, int LastSequence, long BaseOffset);

    private sealed class Producer
    {
        private int _next;

        public short Epoch { get; set; }
        public long LastTimestamp { get; set; }

        /// <summary>How many of <see cref="Batches"/> there are.</summary>
        public int Count { get; set; }

        public WrittenBatch[] Batches { get; } = new WrittenBatch[RememberedBatches];

        public WrittenBatch Latest { get; private set; }

        public void Remember(WrittenBatch batch)
        {
            if (Count == 0)
                _next = 0;
            Batches[_next] = Latest = batch;
            _next = (_next + 1) % RememberedBatches;
            Count = Math.Min(Count + 1, RememberedBatches);
        }

        public void CutAt(long offset)
        {
            var kept = Batches[..Count].Where(b => b.BaseOffset < offset).OrderBy(b => b.BaseOffset).ToList();
            Count = 0;
            kept.ForEach(Remember);
        }
    }
}

/// <summary>How a batch follows on the ones its producer wrote before.</summary>
public enum ProducerSequenceState
{
    /// <summary>Nothing is known of the producer in this partition.</summary>
    Unknown,

    /// <summary>It is the next one.</summary>
    Next,

    /// <summary>It was written already.</summary>
    Duplicate,

    /// <summary>One before it is missing.</summary>
    OutOfOrder,

    /// <summary>A newer instance of the producer has taken over.</summary>
    Fenced,
}

/// <summary>What <see cref="ProducerHistory.Check"/> found.</summary>
/// <param name="State">How the batch follows on.</param>
/// <param name="DuplicateOffset">The offset it was written at already, or -1.</param>
public readonly record struct ProducerSequence(ProducerSequenceState State, long DuplicateOffset = -1);

/// <summary>A producer that wrote to a partition.</summary>
/// <param name="ProducerId">The id of the producer.</param>
/// <param name="Epoch">The epoch of the producer.</param>
/// <param name="LastSequence">The sequence number of the last record, or -1.</param>
/// <param name="LastTimestamp">When it wrote last, in Unix milliseconds.</param>
/// <param name="TransactionStartOffset">The first offset of its open transaction, or -1.</param>
public readonly record struct PartitionProducer(long ProducerId, short Epoch, int LastSequence, long LastTimestamp, long TransactionStartOffset);
