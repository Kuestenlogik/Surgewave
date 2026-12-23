using System.Globalization;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The leaders a partition's records come from (KIP-101): for each leader epoch, the offset of its first record. Two
/// replicas hold the same records up to where these part, which is what a follower drops its records down to.
/// </summary>
/// <remarks>
/// Kept in a file next to the segments for a log that is on disk. The epoch in the header of a batch is not enough: the
/// batches of a version before this one carry what their producer put there.
/// </remarks>
internal sealed class LeaderEpochs
{
    private const string FileName = "leader-epochs";

    private readonly Lock _gate = new();
    private readonly List<EpochEnd> _starts = [];
    private readonly string? _path;

    /// <param name="directory">The directory of the partition, or null for a log that is not on disk.</param>
    public LeaderEpochs(string? directory)
    {
        _path = directory is null ? null : Path.Combine(directory, FileName);
        if (_path is null || !File.Exists(_path))
            return;

        foreach (var line in File.ReadLines(_path))
        {
            var parts = line.Split(' ');
            if (parts.Length != 2
                || !int.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out var epoch)
                || !long.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out var start)
                || (_starts.Count > 0 && (epoch <= _starts[^1].Epoch || start < _starts[^1].Offset)))
            {
                // Nothing after a line that cannot be read is known: the log is then compared from there on back.
                break;
            }

            _starts.Add(new EpochEnd(epoch, start));
        }
    }

    /// <summary>The epoch of the last record, or -1 where it is not known.</summary>
    public int Latest
    {
        get { lock (_gate) return _starts.Count == 0 ? -1 : _starts[^1].Epoch; }
    }

    /// <summary>Notes that the records from <paramref name="startOffset"/> on are of <paramref name="epoch"/>.</summary>
    public void Begin(int epoch, long startOffset)
    {
        lock (_gate)
        {
            if (epoch < 0 || (_starts.Count > 0 && epoch <= _starts[^1].Epoch))
                return;

            // An epoch in which nothing was written has no records.
            _starts.RemoveAll(s => s.Offset >= startOffset);
            _starts.Add(new EpochEnd(epoch, startOffset));
            Save();
        }
    }

    /// <summary>
    /// The end of <paramref name="epoch"/>, or of the last one before it where this log has none of its records. Null
    /// where this log cannot tell, which is a log that has only records of a version before this one.
    /// </summary>
    public EpochEnd? EndOf(int epoch, long logEndOffset)
    {
        lock (_gate)
        {
            if (epoch < 0 || _starts.Count == 0 || epoch > _starts[^1].Epoch)
                return null;
            if (epoch < _starts[0].Epoch)
                return new EpochEnd(epoch, _starts[0].Offset);

            var index = _starts.FindLastIndex(s => s.Epoch <= epoch);
            return new EpochEnd(_starts[index].Epoch, index + 1 < _starts.Count ? _starts[index + 1].Offset : logEndOffset);
        }
    }

    /// <summary>Forgets the epochs whose records are gone, which are those from <paramref name="endOffset"/> on.</summary>
    public void CutAt(long endOffset)
    {
        lock (_gate)
        {
            if (_starts.RemoveAll(s => s.Offset >= endOffset) > 0)
                Save();
        }
    }

    // Before the records it is about: a log shorter than its epochs say is cut to size when it is opened.
    private void Save()
    {
        if (_path is null)
            return;

        using (var stream = new FileStream(_path + ".tmp", FileMode.Create, FileAccess.Write))
        {
            using (var writer = new StreamWriter(stream, leaveOpen: true))
            {
                foreach (var (epoch, start) in _starts)
                    writer.Write(string.Create(CultureInfo.InvariantCulture, $"{epoch} {start}\n"));
            }

            stream.Flush(flushToDisk: true);
        }

        File.Move(_path + ".tmp", _path, overwrite: true);
    }
}

/// <summary>Where the records of a leader epoch end: the offset behind the last of them.</summary>
/// <param name="Epoch">The leader epoch.</param>
/// <param name="Offset">The offset.</param>
public readonly record struct EpochEnd(int Epoch, long Offset);
