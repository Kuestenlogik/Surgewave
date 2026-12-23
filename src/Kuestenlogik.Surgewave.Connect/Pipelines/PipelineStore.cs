using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Connect.Pipelines;

/// <summary>
/// Stores pipeline definitions in a Surgewave topic for persistence.
/// Uses Surgewave native client for high-performance direct communication.
/// </summary>
public sealed class PipelineStore : IAsyncDisposable
{
    private const string PipelinesTopic = "_surgewave-pipelines";

    private readonly ConnectWorkerConfig _config;
    private readonly ILogger<PipelineStore> _logger;
    private readonly ConcurrentDictionary<string, PipelineDefinition> _pipelines = new();
    private SurgewaveNativeClient? _client;
    private bool _isLoaded;

    /// <summary>Creates the store of pipeline definitions.</summary>
    public PipelineStore(ConnectWorkerConfig config, ILogger<PipelineStore> logger)
    {
        _config = config;
        _logger = logger;
    }

    /// <summary>
    /// Initialize the Surgewave native client connection.
    /// </summary>
    private async Task EnsureConnectedAsync(CancellationToken cancellationToken = default)
    {
        // What is stored outlives the broker that took it.
        _client ??= new SurgewaveNativeClient(_config.BootstrapServers) { Sasl = _config.Sasl, AutoReconnect = true, RequiredAcks = -1 };
        await _client.ConnectAsync(cancellationToken);
    }

    /// <summary>
    /// Load all pipeline definitions from the topic. A topic that cannot be read is an error: the pipelines in it are
    /// not to be taken for none.
    /// </summary>
    public async Task LoadAsync(CancellationToken cancellationToken = default)
    {
        if (_isLoaded)
        {
            return;
        }

        await EnsureConnectedAsync(cancellationToken);
        await EnsureTopicExistsAsync(cancellationToken);

        foreach (var (id, json) in await CompactedStoreReader.ReadAsync(_client!, PipelinesTopic, cancellationToken))
        {
            try
            {
                if (JsonSerializer.Deserialize<PipelineDefinition>(json) is { } pipeline)
                    _pipelines[id] = pipeline;
            }
            catch (JsonException ex)
            {
                _logger.LogWarning(ex, "Invalid pipeline JSON for: {Id}", id);
            }
        }

        _logger.LogInformation("Loaded {Count} pipeline(s) from store", _pipelines.Count);
        _isLoaded = true;
    }

    private async Task EnsureTopicExistsAsync(CancellationToken cancellationToken)
    {
        if ((await _client!.Topics.ListAsync(cancellationToken)).Any(t => t.Name == PipelinesTopic))
            return;

        try
        {
            await _client.Topics.Create(PipelinesTopic)
                .WithPartitions(1)
                .WithReplicationFactor(_config.InternalTopicReplicationFactor)
                .WithCompaction()
                .ExecuteAsync(cancellationToken);
            _logger.LogInformation("Created pipeline store topic: {Topic}", PipelinesTopic);
        }
        catch (ProtocolException)
        {
            // Another worker created it meanwhile; anything else fails the start.
            if (!(await _client.Topics.ListAsync(cancellationToken)).Any(t => t.Name == PipelinesTopic))
                throw;
        }
    }

    /// <summary>
    /// Get all pipeline definitions.
    /// </summary>
    public IReadOnlyList<PipelineDefinition> GetAll()
    {
        return _pipelines.Values.ToList();
    }

    /// <summary>
    /// Get a pipeline by ID.
    /// </summary>
    public PipelineDefinition? Get(string id)
    {
        return _pipelines.TryGetValue(id, out var pipeline) ? pipeline : null;
    }

    /// <summary>
    /// Save a pipeline definition.
    /// </summary>
    public async Task SaveAsync(PipelineDefinition pipeline, CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(cancellationToken);

        var key = Encoding.UTF8.GetBytes(pipeline.Id);
        var value = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(pipeline));

        await _client!.Messaging.SendAsync(
            PipelinesTopic,
            partition: 0,
            key: key,
            value: value,
            cancellationToken: cancellationToken);

        _pipelines[pipeline.Id] = pipeline;
        _logger.LogInformation("Saved pipeline: {Id} ({Name})", pipeline.Id, pipeline.Name);
    }

    /// <summary>
    /// Delete a pipeline definition (tombstone).
    /// </summary>
    public async Task DeleteAsync(string id, CancellationToken cancellationToken = default)
    {
        await EnsureConnectedAsync(cancellationToken);

        var key = Encoding.UTF8.GetBytes(id);

        // Send tombstone (empty value) for compacted topic
        await _client!.Messaging.SendAsync(
            PipelinesTopic,
            partition: 0,
            key: key,
            value: [], // Empty array as tombstone marker
            cancellationToken: cancellationToken);

        _pipelines.TryRemove(id, out _);
        _logger.LogInformation("Deleted pipeline: {Id}", id);
    }

    /// <summary>
    /// Update a pipeline's status.
    /// </summary>
    public async Task UpdateStatusAsync(string id, PipelineStatus status, string? error = null, CancellationToken cancellationToken = default)
    {
        if (!_pipelines.TryGetValue(id, out var pipeline))
        {
            throw new InvalidOperationException($"Pipeline '{id}' not found");
        }

        var updated = pipeline with
        {
            Status = status,
            Error = error,
            UpdatedAt = DateTimeOffset.UtcNow
        };

        await SaveAsync(updated, cancellationToken);
    }

    /// <summary>
    /// Update a pipeline's schedule configuration.
    /// </summary>
    public async Task UpdateScheduleAsync(string id, ScheduleConfig schedule, CancellationToken cancellationToken = default)
    {
        if (!_pipelines.TryGetValue(id, out var pipeline))
        {
            throw new InvalidOperationException($"Pipeline '{id}' not found");
        }

        var updated = pipeline with
        {
            Schedule = schedule,
            UpdatedAt = DateTimeOffset.UtcNow
        };

        await SaveAsync(updated, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_client != null)
        {
            await _client.DisposeAsync();
            _client = null;
        }
    }
}
