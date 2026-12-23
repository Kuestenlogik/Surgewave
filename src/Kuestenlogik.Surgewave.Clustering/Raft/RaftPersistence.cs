using System.Buffers.Binary;
using System.Text.Json;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Clustering.Raft;

/// <summary>
/// Persists Raft state (currentTerm, votedFor, log, snapshots) to disk.
/// </summary>
/// <remarks>
/// What this says is saved is on disk, not in the operating system's cache: a vote is answered and an entry counts
/// for a commit on the strength of it, and a node that comes back from a power loss without the vote it cast or the
/// entry it acknowledged breaks what Raft rests on (#260). What it loads is what was saved or an error: a state
/// file, a log or a snapshot that cannot be read is not taken for one that was never written (#261).
/// </remarks>
public sealed partial class RaftPersistence
{
    private const int SnapshotHeaderSize = 40;

    private readonly ILogger<RaftPersistence> _logger;
    private readonly string _dataDirectory;
    private readonly string _stateFile;
    private readonly string _snapshotDirectory;
    private readonly RaftLogFile _log;
    private readonly Action<FileStream> _flushToDisk;

    // Term and vote are saved from several paths (own election, granting a vote, following a new leader),
    // concurrently. Unserialised, two saves wrote the same .tmp file at once ("being used by another
    // process", #184), and an older save could land after a newer one and take the term back.
    private readonly Lock _stateLock = new();
    private int _savedTerm = -1;
    private int? _savedVotedFor;

    /// <summary>Creates the store that keeps term, vote, log and snapshot in the configured data directory.</summary>
    public RaftPersistence(ILogger<RaftPersistence> logger, ClusteringConfig config)
        : this(logger, config, DurableFile.FlushToDisk)
    {
    }

    /// <summary>
    /// As the public constructor, with the flush to disk handed in — test-only (via InternalsVisibleTo), so a test
    /// can hold a write at the point where it is written and not yet durable.
    /// </summary>
    internal RaftPersistence(ILogger<RaftPersistence> logger, ClusteringConfig config, Action<FileStream> flushToDisk)
    {
        _logger = logger;
        _flushToDisk = flushToDisk;
        _dataDirectory = config.ResolvedRaftDataDirectory;
        _stateFile = Path.Combine(_dataDirectory, "raft-state.json");
        _snapshotDirectory = Path.Combine(_dataDirectory, "snapshots");
        _log = new RaftLogFile(logger, Path.Combine(_dataDirectory, "raft-log.bin"), flushToDisk);
    }

    /// <summary>
    /// Ensure the data directory exists.
    /// </summary>
    public void EnsureDirectoryExists()
    {
        if (!Directory.Exists(_dataDirectory))
        {
            Directory.CreateDirectory(_dataDirectory);
            LogDirectoryCreated(_dataDirectory);
        }
    }

    /// <summary>
    /// Load persistent state (currentTerm, votedFor).
    /// </summary>
    /// <remarks>
    /// No state file is the state of a node that never ran. One that is there and cannot be read is an
    /// <see cref="InvalidDataException"/>: it used to be answered with term 0 and no vote, and a node that starts on
    /// that votes again in a term it has voted in.
    /// </remarks>
    public async Task<RaftPersistentState> LoadStateAsync(CancellationToken ct)
    {
        EnsureDirectoryExists();

        if (!File.Exists(_stateFile))
        {
            return new RaftPersistentState(0, null);
        }

        var json = await File.ReadAllTextAsync(_stateFile, ct).ConfigureAwait(false);

        RaftPersistentState? state;
        try
        {
            state = JsonSerializer.Deserialize(json, ClusteringJsonContext.Default.RaftPersistentState);
        }
        catch (JsonException ex)
        {
            throw UnreadableState(ex);
        }

        if (state is null)
            throw UnreadableState(null);

        lock (_stateLock)
        {
            _savedTerm = state.CurrentTerm;
            _savedVotedFor = state.VotedFor;
        }

        LogStateLoaded(state.CurrentTerm, state.VotedFor);
        return state;
    }

    private InvalidDataException UnreadableState(Exception? inner) => new(
        $"The Raft state file '{_stateFile}' cannot be read. It holds the term this node is in and the vote it cast in it; " +
        "starting without them would let the node vote a second time in that term, so it does not start.",
        inner);

    /// <summary>
    /// Save persistent state (currentTerm, votedFor). On disk when this returns.
    /// </summary>
    /// <remarks>
    /// One save at a time, and never backwards: a state older than the one on disk — a lower term, or the same
    /// term without the vote already cast in it — is skipped. The file is a few bytes, so it is written
    /// synchronously under the lock rather than holding an async lock across the write.
    /// </remarks>
    public Task SaveStateAsync(int currentTerm, int? votedFor, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        EnsureDirectoryExists();

        lock (_stateLock)
        {
            if (currentTerm < _savedTerm || (currentTerm == _savedTerm && votedFor is null && _savedVotedFor is not null))
                return Task.CompletedTask;

            var state = new RaftPersistentState(currentTerm, votedFor);
            var json = JsonSerializer.SerializeToUtf8Bytes(state, ClusteringJsonContext.Default.RaftPersistentState);

            // Written beside the state file and put in its place, so that a crash leaves the old state or the new
            // one; flushed before and written through after, so that a power loss does too.
            var tempFile = _stateFile + ".tmp";
            using (var file = new FileStream(tempFile, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                file.Write(json);
                _flushToDisk(file);
            }

            DurableFile.Replace(tempFile, _stateFile);

            _savedTerm = currentTerm;
            _savedVotedFor = votedFor;
        }

        LogStateSaved(currentTerm, votedFor);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Load log entries from disk.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A log that cannot be opened or read is an error, and the caller's: it used to be logged and answered with no
    /// entries, which a node takes for the log of a broker that never ran. That node then led a new cluster — a new
    /// cluster id, none of the topics — and appended its entries, numbered from 1 again, behind the ones it could
    /// not read.
    /// </para>
    /// <para>
    /// A write the last run did not complete is cut off the end of the file. A log that is damaged elsewhere is an
    /// <see cref="InvalidDataException"/>; <see cref="RaftLogFile"/> says what tells the two apart.
    /// </para>
    /// </remarks>
    public Task<List<RaftLogEntry>> LoadLogAsync(CancellationToken ct)
    {
        EnsureDirectoryExists();
        return Task.Run(_log.Load, ct);
    }

    /// <summary>
    /// Appends entries to the log file, behind every write asked for before this call. The task completes when
    /// they are on disk.
    /// </summary>
    /// <remarks>
    /// The write is queued before this returns, so a caller that calls under a lock has its writes on disk in the
    /// order it took the lock in, and waits for the task outside it (#262). Not cancellable: the caller already
    /// holds the entries in its own log.
    /// </remarks>
    public Task AppendEntriesAsync(IEnumerable<RaftLogEntry> entries)
    {
        EnsureDirectoryExists();
        return _log.Append([.. entries]);
    }

    /// <summary>
    /// Removes the entry with <paramref name="fromIndex"/> and all following ones from the log file, behind every
    /// write asked for before this call. The task completes when that is on disk.
    /// </summary>
    public Task TruncateLogAsync(long fromIndex)
    {
        EnsureDirectoryExists();
        return _log.TruncateFrom(fromIndex);
    }

    /// <summary>
    /// The index and the term of the last entry a snapshot took the place of and that is not in the log file any more
    /// (#354); 0 and 0 for a log that starts with its first entry. Known once <see cref="LoadLogAsync"/> has read it.
    /// </summary>
    public (long Index, int Term) LogBase => _log.Base;

    /// <summary>
    /// Drops the entries up to <paramref name="index"/> from the log file, behind every write asked for before this
    /// call: a snapshot that is on disk has taken their place. The task completes when that is on disk.
    /// </summary>
    public Task DropLogUpToAsync(long index, int term)
    {
        EnsureDirectoryExists();
        return _log.DropUpTo(index, term);
    }

    /// <summary>
    /// Leaves an empty log that goes on behind <paramref name="index"/>, the last entry of a snapshot that is on disk.
    /// The task completes when that is on disk.
    /// </summary>
    public Task StartLogBehindAsync(long index, int term)
    {
        EnsureDirectoryExists();
        return _log.StartBehind(index, term);
    }

    /// <summary>
    /// Completes when every log write asked for so far is on disk, and fails if one of them failed.
    /// </summary>
    public Task LogWritten => _log.Written;

    /// <summary>
    /// Save a snapshot to disk.
    /// </summary>
    public async Task SaveSnapshotAsync(RaftSnapshot snapshot, CancellationToken ct)
    {
        EnsureSnapshotDirectoryExists();

        var filename = GetSnapshotFilename(snapshot.LastIndex, snapshot.LastTerm);
        var filepath = Path.Combine(_snapshotDirectory, filename);
        var tempFile = filepath + ".tmp";

        // "SWRSNAP1", then the checksum of all behind it, then
        // [lastIndex:8][lastTerm:4][votersIndex:8][votersLength:4][dataLength:4], the voters and the data.
        var voters = snapshot.Voters is null ? [] : VoterSetEntry.Encode(snapshot.Voters);
        var bytes = new byte[SnapshotHeaderSize + voters.Length + snapshot.Data.Length];
        SnapshotFormat.CopyTo(bytes);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(12), snapshot.LastIndex);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(20), snapshot.LastTerm);
        BinaryPrimitives.WriteInt64LittleEndian(bytes.AsSpan(24), snapshot.VotersIndex);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(32), voters.Length);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(36), snapshot.Data.Length);
        voters.CopyTo(bytes, SnapshotHeaderSize);
        snapshot.Data.CopyTo(bytes, SnapshotHeaderSize + voters.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(8), Crc32C.Compute((ReadOnlySpan<byte>)bytes.AsSpan(12)));

        await using (var stream = new FileStream(tempFile, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            await stream.WriteAsync(bytes, ct).ConfigureAwait(false);
            _flushToDisk(stream);
        }

        DurableFile.Replace(tempFile, filepath);
        LogSnapshotSaved(snapshot.LastIndex, snapshot.LastTerm, snapshot.Data.Length);
    }

    /// <summary>
    /// Load a snapshot from disk by the index and the term of its last entry. Null if there is none; an
    /// <see cref="InvalidDataException"/> if there is one that cannot be read.
    /// </summary>
    public async Task<RaftSnapshot?> LoadSnapshotAsync(long lastIndex, int lastTerm, CancellationToken ct)
    {
        var filename = GetSnapshotFilename(lastIndex, lastTerm);
        var filepath = Path.Combine(_snapshotDirectory, filename);

        if (!File.Exists(filepath))
        {
            return null;
        }

        var snapshot = ReadSnapshot(filepath, await File.ReadAllBytesAsync(filepath, ct).ConfigureAwait(false));
        LogSnapshotLoaded(snapshot.LastIndex, snapshot.LastTerm, snapshot.Data.Length);
        return snapshot;
    }

    /// <summary>
    /// Get the latest snapshot if one exists. An <see cref="InvalidDataException"/> if it cannot be read.
    /// </summary>
    public RaftSnapshot? LoadLatestSnapshot()
    {
        if (!Directory.Exists(_snapshotDirectory))
            return null;

        var latest = Directory.GetFiles(_snapshotDirectory, "snapshot-*.bin")
            .OrderByDescending(f => f)
            .FirstOrDefault();

        return latest is null ? null : ReadSnapshot(latest, File.ReadAllBytes(latest));
    }

    /// <summary>
    /// Delete old snapshots keeping only the latest N.
    /// </summary>
    public void CleanupOldSnapshots(int keepCount = 3)
    {
        if (!Directory.Exists(_snapshotDirectory))
            return;

        var files = Directory.GetFiles(_snapshotDirectory, "snapshot-*.bin")
            .OrderByDescending(f => f)
            .Skip(keepCount)
            .ToList();

        foreach (var file in files)
        {
            try
            {
                File.Delete(file);
                LogSnapshotDeleted(file);
            }
            catch (Exception ex)
            {
                LogSnapshotDeleteError(file, ex);
            }
        }
    }

    private void EnsureSnapshotDirectoryExists()
    {
        if (!Directory.Exists(_snapshotDirectory))
        {
            Directory.CreateDirectory(_snapshotDirectory);
        }
    }

    private static string GetSnapshotFilename(long lastIndex, int lastTerm)
    {
        return $"snapshot-{lastIndex:D20}-{lastTerm:D10}.bin";
    }

    private static ReadOnlySpan<byte> SnapshotFormat => "SWRSNAP1"u8;

    private static RaftSnapshot ReadSnapshot(string path, ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length >= SnapshotHeaderSize && bytes.StartsWith(SnapshotFormat)
            && Crc32C.Compute(bytes[12..]) == BinaryPrimitives.ReadUInt32LittleEndian(bytes[8..]))
        {
            var votersLength = BinaryPrimitives.ReadInt32LittleEndian(bytes[32..]);
            var dataLength = BinaryPrimitives.ReadInt32LittleEndian(bytes[36..]);
            if (votersLength >= 0 && dataLength >= 0 && (long)SnapshotHeaderSize + votersLength + dataLength == bytes.Length)
            {
                var voters = bytes.Slice(SnapshotHeaderSize, votersLength);
                return new RaftSnapshot(
                    BinaryPrimitives.ReadInt64LittleEndian(bytes[12..]),
                    BinaryPrimitives.ReadInt32LittleEndian(bytes[20..]),
                    bytes[(SnapshotHeaderSize + votersLength)..].ToArray(),
                    votersLength == 0 ? null : VoterSetEntry.Decode(voters.ToArray()),
                    BinaryPrimitives.ReadInt64LittleEndian(bytes[24..]));
            }
        }

        throw new InvalidDataException(
            $"The snapshot '{path}' cannot be read: its {bytes.Length} bytes are not a snapshot of the metadata log as it was written.");
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Created Raft data directory: {Directory}")]
    private partial void LogDirectoryCreated(string directory);

    [LoggerMessage(Level = LogLevel.Information, Message = "Loaded Raft state: term={Term}, votedFor={VotedFor}")]
    private partial void LogStateLoaded(int term, int? votedFor);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Saved Raft state: term={Term}, votedFor={VotedFor}")]
    private partial void LogStateSaved(int term, int? votedFor);

    [LoggerMessage(Level = LogLevel.Information, Message = "Saved a snapshot of the metadata log up to index {LastIndex} of term {LastTerm}, {Size} bytes")]
    private partial void LogSnapshotSaved(long lastIndex, int lastTerm, int size);

    [LoggerMessage(Level = LogLevel.Information, Message = "Loaded the snapshot of the metadata log up to index {LastIndex} of term {LastTerm}, {Size} bytes")]
    private partial void LogSnapshotLoaded(long lastIndex, int lastTerm, int size);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Deleted old snapshot: {Filename}")]
    private partial void LogSnapshotDeleted(string filename);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Error deleting snapshot: {Filename}")]
    private partial void LogSnapshotDeleteError(string filename, Exception ex);
}

/// <summary>
/// Persistent state for Raft protocol.
/// </summary>
public sealed record RaftPersistentState(int CurrentTerm, int? VotedFor);

/// <summary>
/// A snapshot of the metadata log: what its entries up to one of them say, in their place (#354).
/// </summary>
/// <param name="LastIndex">The index of the last entry it covers.</param>
/// <param name="LastTerm">That entry's term.</param>
/// <param name="Data">What the state machine made of the entries.</param>
/// <param name="Voters">
/// The newest voter set among the entries, which are not there any more to name it; null where none of them did, and the
/// voters are those of the configuration.
/// </param>
/// <param name="VotersIndex">The index of the entry that voter set was in; 0 without one.</param>
public sealed record RaftSnapshot(
    long LastIndex, int LastTerm, byte[] Data, RaftConfiguration? Voters = null, long VotersIndex = 0);
