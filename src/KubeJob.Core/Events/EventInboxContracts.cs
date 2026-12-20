namespace KubeJob.Core.Events;

/// <summary>
/// Durable idempotency boundary for broker-delivered events. The consumer name
/// is the fixed delivery capability (log, data, or notify), not a worker id.
/// </summary>
public interface IEventInboxStore
{
    ValueTask<bool> IsProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default);

    ValueTask MarkProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default);

    /// <summary>Execute once and persist successful processing. Custom stores should override
    /// this operation atomically; the default preserves the legacy check/mark contract only.</summary>
    async ValueTask<T?> ExecuteOnceAsync<T>(string eventId, string consumerName,
        Func<CancellationToken, ValueTask<T>> execute, Func<T, bool> shouldCommit,
        CancellationToken cancellationToken = default) where T : class
    {
        if (await IsProcessedAsync(eventId, consumerName, cancellationToken)) return null;
        var result = await execute(cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        if (shouldCommit(result))
            await MarkProcessedAsync(eventId, consumerName, cancellationToken);
        return result;
    }
}

/// <summary>
/// Prevents an event consumer from silently running without the durable Inbox
/// required for at-least-once broker delivery.
/// </summary>
public sealed class MissingEventInboxStore : IEventInboxStore
{
    private static InvalidOperationException CreateException() => new(
        "A durable event Inbox is required. Configure AddKubeJobPostgreSql before starting an Event consumer.");

    public ValueTask<bool> IsProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default)
        => ValueTask.FromException<bool>(CreateException());

    public ValueTask MarkProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default)
        => ValueTask.FromException(CreateException());
}
