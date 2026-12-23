using System.Globalization;

namespace Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;

/// <summary>One object of a partition: the batches that were written to the store together.</summary>
/// <param name="Offset">The offset of its first record, which it is stored under.</param>
/// <param name="Segment">The base offset of the segment it belongs to.</param>
/// <param name="End">The offset behind its last record.</param>
/// <param name="MaxTimestamp">The largest timestamp of its batches.</param>
/// <param name="Size">Its size in bytes.</param>
internal sealed record ObjectStoreChunk(long Offset, long Segment, long End, long MaxTimestamp, long Size);

/// <summary>
/// What a broker knows of a partition's objects without reading them, in a file in the partition's directory. The store
/// says which objects there are; one this file does not know, because it was lost with the disk, is read once.
/// </summary>
internal sealed class ObjectStoreChunks(string directory)
{
    private readonly Lock _gate = new();
    private Dictionary<long, ObjectStoreChunk>? _known;

    private string FilePath => Path.Combine(directory, "chunks");

    public ObjectStoreChunk? Find(long offset)
    {
        lock (_gate)
            return Known().GetValueOrDefault(offset);
    }

    /// <summary>
    /// Notes an object before it is uploaded: one that is noted and not there is left out, one that is there and not
    /// noted has to be read.
    /// </summary>
    public void Add(ObjectStoreChunk chunk)
    {
        lock (_gate)
        {
            Known()[chunk.Offset] = chunk;
            if (directory.Length == 0)
                return;
            Directory.CreateDirectory(directory);
            File.AppendAllText(
                FilePath,
                string.Create(CultureInfo.InvariantCulture, $"{chunk.Offset} {chunk.Segment} {chunk.End} {chunk.MaxTimestamp} {chunk.Size}\n"));
        }
    }

    public void Clear()
    {
        lock (_gate)
            _known = null;
    }

    private Dictionary<long, ObjectStoreChunk> Known()
    {
        if (_known is not null)
            return _known;

        _known = [];
        foreach (var line in directory.Length > 0 && File.Exists(FilePath) ? File.ReadAllText(FilePath).Split('\n')[..^1] : [])
        {
            // The last one counts: an offset is written anew once the log was cut before it.
            var numbers = line.Split(' ');
            if (numbers.Length == 5 && Array.TrueForAll(numbers, n => long.TryParse(n, CultureInfo.InvariantCulture, out _)))
            {
                var values = Array.ConvertAll(numbers, n => long.Parse(n, CultureInfo.InvariantCulture));
                _known[values[0]] = new(values[0], values[1], values[2], values[3], values[4]);
            }
        }

        return _known;
    }
}
