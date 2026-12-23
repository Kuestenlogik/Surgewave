using System.Collections.Immutable;
using System.Text;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Native;

namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// The documents all instances of Control share, in a compacted topic with one partition (#67). Every instance reads the
/// topic from its start and goes on reading; its log decides which of two changes was the later one.
/// </summary>
public sealed partial class TopicDocuments : BackgroundService, ISharedDocuments
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan RetryPause = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan WriteTimeout = TimeSpan.FromSeconds(10);
    private const int FetchWaitMs = 500;

    private readonly SharedStateOptions _options;
    private readonly Func<IReadOnlyDictionary<string, string>> _own;
    private readonly ILogger<TopicDocuments> _logger;
    private readonly DocumentCipher _cipher;

    private readonly Lock _gate = new();
    private readonly List<(long Offset, TaskCompletionSource Seen)> _waiting = [];
    private ImmutableDictionary<string, string> _documents = ImmutableDictionary<string, string>.Empty;
    private long _next;                       // the offset of the next record that is read; guarded by _gate
    private SurgewaveNativeClient? _client;   // while the topic is read to its end and followed; guarded by _gate

    /// <param name="options">The topic and the secret.</param>
    /// <param name="own">What this instance had in its files. It is written to a topic that nothing was ever written to.</param>
    /// <param name="logger">The log.</param>
    public TopicDocuments(SharedStateOptions options, Func<IReadOnlyDictionary<string, string>> own, ILogger<TopicDocuments> logger)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        _own = own;
        _logger = logger;
        _cipher = new DocumentCipher(options.Key!);
    }

    /// <inheritdoc/>
    public event Action<IReadOnlyCollection<string>>? Changed;

    /// <summary>Whether the topic was read to its end and is followed: only then the state can be changed.</summary>
    public bool IsFollowing
    {
        get
        {
            lock (_gate)
                return _client is not null;
        }
    }

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, string> Get(string prefix)
    {
        ImmutableDictionary<string, string> documents;
        lock (_gate)
            documents = _documents;
        return documents.Where(d => d.Key.StartsWith(prefix, StringComparison.Ordinal)).ToDictionary(StringComparer.Ordinal);
    }

    // The services that write are not asynchronous. On a thread of the pool, for the caller may be the only one of a circuit.
    /// <inheritdoc/>
    public bool Write(IReadOnlyDictionary<string, string?> documents) =>
        Task.Run(() => WriteAsync(documents)).GetAwaiter().GetResult();

    private async Task<bool> WriteAsync(IReadOnlyDictionary<string, string?> documents)
    {
        if (documents.Count == 0)
            return true;

        SurgewaveNativeClient? client;
        lock (_gate)
            client = _client;
        if (client is null)
        {
            LogNotConnected(_options.BootstrapServers!);
            return false;
        }

        using var timeout = new CancellationTokenSource(WriteTimeout);
        try
        {
            var last = await SendAsync(client, documents, timeout.Token).ConfigureAwait(false);
            await SeenAsync(last).WaitAsync(timeout.Token).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex)
        {
            LogNotWritten(ex, _options.Topic);
            return false;
        }
    }

    // The offset of the last record.
    private async Task<long> SendAsync(
        SurgewaveNativeClient client, IReadOnlyDictionary<string, string?> documents, CancellationToken cancellationToken)
    {
        List<(byte[]? Key, byte[] Value)> records = [.. documents.Select(d => ((byte[]?)Encoding.UTF8.GetBytes(d.Key),
            d.Value is null && d.Key.StartsWith(ISharedDocuments.Forgettable, StringComparison.Ordinal) ? [] : _cipher.Seal(d.Key, d.Value)))];
        var first = await client.Messaging.SendBatchAsync(_options.Topic, 0, records, cancellationToken).ConfigureAwait(false);
        return first + records.Count - 1;
    }

    private Task SeenAsync(long offset)
    {
        lock (_gate)
        {
            if (_next > offset)
                return Task.CompletedTask;
            var seen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiting.Add((offset, seen));
            return seen.Task;
        }
    }

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await FollowAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // The state stays as it was last seen, and is not changed until the topic can be read again.
                LogLost(ex, _options.Topic, _options.BootstrapServers!);
            }
            finally
            {
                lock (_gate)
                    _client = null;
            }

            try
            {
                await Task.Delay(RetryPause, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task FollowAsync(CancellationToken cancellationToken)
    {
        var builder = new SurgewaveClientBuilder(_options.BootstrapServers!)
            .UseSurgewaveProtocol()
            .WithClientId("surgewave-control")
            .WithConnectTimeout(ConnectTimeout);
        if (_options.Sasl is { } user)
            builder.WithSasl(user.Mechanism, user.Username, user.Password);
        await using var connection = await builder.BuildAsync(cancellationToken).ConfigureAwait(false);
        var client = connection.NativeClient!;
        await EnsureTopicAsync(client, cancellationToken).ConfigureAwait(false);

        // From the start after every connect: the topic is small, and may be another one than before.
        var end = await client.Messaging.GetLatestOffsetAsync(_options.Topic, 0, cancellationToken).ConfigureAwait(false);
        if (end == 0 && _own() is { Count: > 0 } own)
        {
            end = await SendAsync(client, own.ToDictionary(d => d.Key, d => (string?)d.Value), cancellationToken).ConfigureAwait(false) + 1;
            LogTakenOver(own.Count, _options.Topic);
        }

        var offset = await client.Messaging.GetEarliestOffsetAsync(_options.Topic, 0, cancellationToken).ConfigureAwait(false);
        var read = new Dictionary<string, string>(StringComparer.Ordinal);
        while (offset < end)
            offset = await ReadAsync(client, offset, (key, json) => Put(read, key, json), cancellationToken).ConfigureAwait(false);

        Take(read.ToImmutableDictionary(StringComparer.Ordinal), offset, client);
        LogFollowing(_options.Topic, read.Count);

        while (true)
        {
            var changes = new Dictionary<string, string?>(StringComparer.Ordinal);
            var next = await ReadAsync(client, offset, (key, json) => changes[key] = json, cancellationToken).ConfigureAwait(false);
            if (next == offset)
                continue;
            offset = next;

            var documents = _documents.ToBuilder();
            foreach (var (key, json) in changes)
                Put(documents, key, json);
            Take(documents.ToImmutable(), offset, client);
        }
    }

    private static void Put(IDictionary<string, string> documents, string key, string? json)
    {
        if (json is null)
            documents.Remove(key);
        else
            documents[key] = json;
    }

    private async Task<long> ReadAsync(
        SurgewaveNativeClient client, long offset, Action<string, string?> changed, CancellationToken cancellationToken)
    {
        var result = await client.Messaging.ReceiveAsync(
            _options.Topic, 0, offset, maxWaitMs: FetchWaitMs, cancellationToken: cancellationToken).ConfigureAwait(false);
        foreach (var message in result.Messages)
        {
            offset = message.Offset + 1;
            if (message.Key is not { Length: > 0 } bytes)
                continue;

            var key = Encoding.UTF8.GetString(bytes);
            if (message.Value is not { Length: > 0 } value)
            {
                if (key.StartsWith(ISharedDocuments.Forgettable, StringComparison.Ordinal))
                    changed(key, null);
                else
                    LogForeign(message.Offset, _options.Topic);
            }
            else if (_cipher.TryOpen(key, value, out var json))
            {
                changed(key, json.Length == 0 ? null : json);
            }
            else
            {
                LogForeign(message.Offset, _options.Topic);
            }
        }

        // Past the last message where compaction took the records behind it.
        return Math.Max(offset, result.NextOffset);
    }

    private void Take(ImmutableDictionary<string, string> documents, long next, SurgewaveNativeClient client)
    {
        List<string> keys;
        List<TaskCompletionSource> seen;
        lock (_gate)
        {
            var before = _documents;
            keys = [.. documents.Where(d => before.GetValueOrDefault(d.Key) != d.Value).Select(d => d.Key),
                .. before.Keys.Where(key => !documents.ContainsKey(key))];
            _documents = documents;
            _next = next;
            _client = client;
            seen = [.. _waiting.Where(w => w.Offset < next).Select(w => w.Seen)];
            _waiting.RemoveAll(w => w.Offset < next || w.Seen.Task.IsCompleted);
        }

        foreach (var waiting in seen)
            waiting.TrySetResult();
        if (keys.Count > 0)
            Changed?.Invoke(keys);
    }

    private async Task EnsureTopicAsync(SurgewaveNativeClient client, CancellationToken cancellationToken)
    {
        if (await ExistsAsync().ConfigureAwait(false))
            return;
        try
        {
            await client.Topics.Create(_options.Topic)
                .WithPartitions(1)
                .WithReplicationFactor(_options.ReplicationFactor)
                .WithCompaction()
                .ExecuteAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ProtocolException)
        {
            // Another instance created it meanwhile.
            if (!await ExistsAsync().ConfigureAwait(false))
                throw;
        }

        async Task<bool> ExistsAsync() =>
            (await client.Topics.ListAsync(cancellationToken).ConfigureAwait(false)).Any(t => t.Name == _options.Topic);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Control shares its state in topic {Topic}: {Count} documents")]
    private partial void LogFollowing(string topic, int count);

    [LoggerMessage(Level = LogLevel.Information, Message = "The {Count} documents of this instance's files were written to the new topic {Topic}")]
    private partial void LogTakenOver(int count, string topic);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Control's shared state in topic {Topic} on {BootstrapServers} cannot be read at the moment; it can be used but not changed")]
    private partial void LogLost(Exception ex, string topic, string bootstrapServers);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Control's shared state cannot be changed without a connection to {BootstrapServers}")]
    private partial void LogNotConnected(string bootstrapServers);

    [LoggerMessage(Level = LogLevel.Error, Message = "A change of Control's shared state was not written to topic {Topic}")]
    private partial void LogNotWritten(Exception ex, string topic);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The record at offset {Offset} of topic {Topic} is not one of an instance of Control with this key and is ignored")]
    private partial void LogForeign(long offset, string topic);
}
