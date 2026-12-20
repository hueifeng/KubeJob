namespace KubeJob.Core.Runtime;

/// <summary>Optional durable duplicate-suppression boundary for BrokerNative jobs.
/// Implementations commit only successful executions and scope identity by logical queue.</summary>
public interface IBrokerNativeJobInboxStore
{
    ValueTask<T?> ExecuteOnceAsync<T>(string queue, string messageId,
        Func<CancellationToken, ValueTask<T>> execute, Func<T, bool> shouldCommit,
        CancellationToken cancellationToken = default) where T : class;
}
