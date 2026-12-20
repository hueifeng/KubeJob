using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace KubeJob.Transport.Kafka;

/// <summary>
/// Keeps each assigned partition serial while permitting different partitions
/// to execute in parallel. Only the consumer loop touches the Kafka consumer.
/// Revoked/lost work is canceled and detached; it must never commit an offset.
/// </summary>
internal sealed class KafkaPartitionDispatcher
{
    private readonly SemaphoreSlim _slots;
    private readonly ILogger _logger;
    private readonly Dictionary<TopicPartition, Pending> _pending = [];

    public KafkaPartitionDispatcher(int maxConcurrency, ILogger logger)
    {
        _slots = new SemaphoreSlim(maxConcurrency, maxConcurrency);
        _logger = logger;
    }

    public bool TryDispatch(
        ConsumeResult<string, byte[]> record,
        Func<ConsumeResult<string, byte[]>, CancellationToken, Task> handler,
        CancellationToken stoppingToken)
    {
        if (_pending.ContainsKey(record.TopicPartition))
        {
            return false;
        }

        var lifetime = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        // A synchronously blocking user handler must not block Kafka's poll loop.
        var operation = Task.Run(() => ExecuteAsync(record, handler, lifetime.Token));
        _pending.Add(record.TopicPartition, new Pending(record, operation, lifetime));
        return true;
    }

    public void Revoke(IEnumerable<TopicPartition> partitions)
    {
        foreach (var partition in partitions)
        {
            if (_pending.Remove(partition, out var pending))
            {
                _ = ObserveRevokedAsync(pending);
            }
        }
    }

    public void Stop() => Revoke(_pending.Keys.ToArray());

    public async Task DrainCompletedAsync(
        IConsumer<string, byte[]> consumer,
        Func<ConsumeResult<string, byte[]>, Task> commit,
        Action<ConsumeResult<string, byte[]>, Exception> recover)
    {
        var completed = _pending
            .Where(pair => pair.Value.Operation.IsCompleted)
            .Select(pair => pair.Key)
            .ToArray();

        foreach (var partition in completed)
        {
            var pending = _pending[partition];
            _pending.Remove(partition);
            try
            {
                await pending.Operation;
                await commit(pending.Record);
            }
            catch (Exception exception)
            {
                recover(pending.Record, exception);
            }
            finally
            {
                pending.Lifetime.Dispose();
                consumer.Resume([partition]);
            }
        }
    }

    private async Task ObserveRevokedAsync(Pending pending)
    {
        try
        {
            // CancelAsync requests cancellation immediately without running
            // arbitrary handler callbacks on Kafka's consumer thread.
            await pending.Lifetime.CancelAsync();
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "Kafka cancellation failed for revoked partition {Partition}", pending.Record.TopicPartition);
        }

        try
        {
            await pending.Operation;
        }
        catch (OperationCanceledException) when (pending.Lifetime.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "Kafka revoked delivery {Offset} failed after losing ownership", pending.Record.TopicPartitionOffset);
        }
        finally
        {
            pending.Lifetime.Dispose();
        }
    }

    private async Task ExecuteAsync(
        ConsumeResult<string, byte[]> record,
        Func<ConsumeResult<string, byte[]>, CancellationToken, Task> handler,
        CancellationToken stoppingToken)
    {
        // Delayed records pause their partition, not a handler execution slot.
        // Independent main and retry-tier partitions can continue processing.
        var due = KafkaMessageHeaders.GetNotBefore(record.Message?.Headers);
        if (due is { } notBefore)
        {
            var remaining = notBefore - DateTimeOffset.UtcNow;
            if (remaining > TimeSpan.Zero)
                await Task.Delay(remaining > TimeSpan.FromMinutes(30) ? TimeSpan.FromMinutes(30) : remaining, stoppingToken);
        }
        await _slots.WaitAsync(stoppingToken);
        try
        {
            stoppingToken.ThrowIfCancellationRequested();
            await handler(record, stoppingToken);
            stoppingToken.ThrowIfCancellationRequested();
        }
        finally
        {
            _slots.Release();
        }
    }

    private sealed record Pending(
        ConsumeResult<string, byte[]> Record,
        Task Operation,
        CancellationTokenSource Lifetime);
}
