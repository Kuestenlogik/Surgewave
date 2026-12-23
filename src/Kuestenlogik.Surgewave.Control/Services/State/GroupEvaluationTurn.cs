using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Control.Services.Alerting;

namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// The instance that evaluates the alert rules is the one to which the broker gives the one partition of the shared
/// state in a consumer group of all instances (#67). When it ends, the group gives the partition to another one.
/// </summary>
public sealed partial class GroupEvaluationTurn(SharedStateOptions options, ILogger<GroupEvaluationTurn> logger)
    : BackgroundService, IAlertEvaluationTurn
{
    private static readonly TimeSpan RetryPause = TimeSpan.FromSeconds(2);

    private volatile bool _mine;

    /// <inheritdoc/>
    public bool IsMine => _mine;

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var consumer = new SurgewaveConsumer<byte[], byte[]>(o =>
                {
                    o.BootstrapServers = options.BootstrapServers;
                    o.Sasl = options.Sasl;
                    o.GroupId = $"{options.Topic}-alerting";
                    o.ClientId = "surgewave-control-alerting";
                    o.EnableAutoCommit = false;
                    o.AutoOffsetReset = AutoOffsetReset.Latest;
                    o.SessionTimeoutMs = 10_000;
                    o.HeartbeatIntervalMs = 2_000;
                });
                consumer.Subscribe(options.Topic);
                while (true)
                {
                    // The records are of no interest here. Consuming is what follows the group.
                    await consumer.ConsumeAsync(TimeSpan.FromSeconds(1), stoppingToken).ConfigureAwait(false);

                    // While no broker answers it stays whose it was: somebody has to say so.
                    if (consumer.IsConnected)
                        Take(consumer.Assignment.Count > 0);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                LogRetry(ex);
            }

            try
            {
                await Task.Delay(RetryPause, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    private void Take(bool mine)
    {
        if (_mine == mine)
            return;
        _mine = mine;
        LogTurn(mine ? "This" : "Another");
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "{Which} instance of Control evaluates the alert rules")]
    private partial void LogTurn(string which);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The group of the alert evaluation is joined again")]
    private partial void LogRetry(Exception ex);
}
