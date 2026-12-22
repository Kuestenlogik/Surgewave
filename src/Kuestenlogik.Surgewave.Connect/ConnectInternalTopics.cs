using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Native;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Connect;

/// <summary>
/// The config, offsets and status topics of a Connect worker.
/// </summary>
public static partial class ConnectInternalTopics
{
    /// <summary>
    /// Creates the config, offsets and status topics that are missing, compacted, as Kafka Connect does (#215). A
    /// client that cannot create topics — one on the Kafka protocol — needs them to exist, and the log says which.
    /// </summary>
    public static async Task EnsureAsync(
        ISurgewaveClient client, ConnectWorkerConfig config, ILogger logger, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(logger);

        (string Name, int Partitions)[] internalTopics =
        [
            (config.ConfigTopic, 1),
            (config.OffsetsTopic, config.OffsetsTopicPartitions),
            (config.StatusTopic, config.StatusTopicPartitions),
        ];

        if (client.NativeClient?.Topics is not { } topics)
        {
            LogCannotCreate(logger, client.Protocol.ToString(), string.Join(", ", internalTopics.Select(t => t.Name)));
            return;
        }

        var existing = (await topics.ListAsync(cancellationToken).ConfigureAwait(false))
            .Select(t => t.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var (name, partitions) in internalTopics)
        {
            if (existing.Contains(name))
                continue;
            try
            {
                await topics.Create(name)
                    .WithPartitions(partitions)
                    .WithReplicationFactor(config.InternalTopicReplicationFactor)
                    .WithCompaction()
                    .ExecuteAsync(cancellationToken).ConfigureAwait(false);
                LogCreated(logger, name, partitions);
            }
            catch (ProtocolException)
            {
                // Another worker created it meanwhile; anything else fails the start, naming the topic.
                if (!(await topics.ListAsync(cancellationToken).ConfigureAwait(false)).Any(t => t.Name == name))
                    throw;
            }
        }
    }

    [LoggerMessage(Level = LogLevel.Warning,
        Message = "Connect worker cannot create its internal topics over the {Protocol} protocol; {Topics} must exist")]
    private static partial void LogCannotCreate(ILogger logger, string protocol, string topics);

    [LoggerMessage(Level = LogLevel.Information, Message = "Created Connect topic {Topic} with {Partitions} partition(s)")]
    private static partial void LogCreated(ILogger logger, string topic, int partitions);
}
