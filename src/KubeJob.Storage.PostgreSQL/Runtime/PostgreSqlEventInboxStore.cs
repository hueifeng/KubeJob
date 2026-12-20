using System.Security.Cryptography;
using System.Text;
using KubeJob.Core.Runtime;
using Dapper;
using KubeJob.Core.Events;
using Npgsql;

namespace KubeJob.Storage.PostgreSQL.Runtime;

/// <summary>
/// PostgreSQL-backed Inbox shared by all broker adapters. A capability owns a
/// single idempotency stream regardless of how many worker replicas consume it.
/// </summary>
public sealed class PostgreSqlEventInboxStore : IEventInboxStore, IBrokerNativeJobInboxStore
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly TimeSpan _idleTransactionTimeout;

    public PostgreSqlEventInboxStore(NpgsqlDataSource dataSource, TimeSpan? idleTransactionTimeout = null)
    {
        _dataSource = dataSource;
        _idleTransactionTimeout = idleTransactionTimeout ?? TimeSpan.FromMinutes(10);
        if (_idleTransactionTimeout < TimeSpan.FromSeconds(1) || _idleTransactionTimeout > TimeSpan.FromDays(1))
            throw new ArgumentOutOfRangeException(nameof(idleTransactionTimeout));
    }

    public async ValueTask<bool> IsProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(eventId, consumerName);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        return await connection.ExecuteScalarAsync<bool>(new CommandDefinition(@"
            SELECT EXISTS (
                SELECT 1
                FROM Kj2_EventInbox
                WHERE EventId = @EventId AND ConsumerName = @ConsumerName);",
            new { EventId = eventId, ConsumerName = consumerName },
            cancellationToken: cancellationToken));
    }

    public async ValueTask MarkProcessedAsync(
        string eventId,
        string consumerName,
        CancellationToken cancellationToken = default)
    {
        ValidateKey(eventId, consumerName);
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await connection.ExecuteAsync(new CommandDefinition(@"
            INSERT INTO Kj2_EventInbox (EventId, ConsumerName, ProcessedAt)
            VALUES (@EventId, @ConsumerName, CURRENT_TIMESTAMP)
            ON CONFLICT (EventId, ConsumerName) DO NOTHING;",
            new { EventId = eventId, ConsumerName = consumerName },
            cancellationToken: cancellationToken));
    }

    private static readonly AsyncLocal<NpgsqlTransaction?> ActiveTransaction = new();

    /// <summary>During ExecuteOnceAsync, opted-in business handlers may use this transaction
    /// and its Connection for writes to the same PostgreSQL database. Do not commit, dispose,
    /// or use it outside the handler. Other connections and external APIs are not atomic.</summary>
    public static NpgsqlTransaction? CurrentTransaction => ActiveTransaction.Value;

    public async ValueTask<T?> ExecuteOnceAsync<T>(
        string eventId, string consumerName, Func<CancellationToken, ValueTask<T>> execute,
        Func<T, bool> shouldCommit, CancellationToken cancellationToken = default) where T : class
    {
        ValidateKey(eventId, consumerName);
        ArgumentNullException.ThrowIfNull(execute);
        ArgumentNullException.ThrowIfNull(shouldCommit);
        if (ActiveTransaction.Value is not null)
            throw new InvalidOperationException("Nested event inbox transactions are not supported.");

        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        // A stalled/non-cooperative handler must not pin a database transaction
        // indefinitely. PostgreSQL enforces this even if the process cannot cancel.
        await connection.ExecuteAsync(new CommandDefinition(
            "SELECT set_config('idle_in_transaction_session_timeout', @TimeoutMs, true);",
            new { TimeoutMs = ((long)_idleTransactionTimeout.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture) },
            transaction, cancellationToken: cancellationToken));
        // The unique key serializes concurrent copies. The provisional inbox
        // row is invisible until the same transaction commits.
        var inserted = await connection.ExecuteAsync(new CommandDefinition(@"
            INSERT INTO Kj2_EventInbox (EventId, ConsumerName, ProcessedAt)
            VALUES (@EventId, @ConsumerName, clock_timestamp())
            ON CONFLICT (EventId, ConsumerName) DO NOTHING;",
            new { EventId = eventId, ConsumerName = consumerName }, transaction,
            cancellationToken: cancellationToken));
        if (inserted == 0)
        {
            await transaction.RollbackAsync(cancellationToken);
            return null;
        }

        var prior = ActiveTransaction.Value;
        ActiveTransaction.Value = transaction;
        T result;
        try
        {
            result = await execute(cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
        }
        finally
        {
            ActiveTransaction.Value = prior;
        }

        if (shouldCommit(result))
        {
            await connection.ExecuteAsync(new CommandDefinition(@"
                UPDATE Kj2_EventInbox SET ProcessedAt = clock_timestamp()
                WHERE EventId = @EventId AND ConsumerName = @ConsumerName;",
                new { EventId = eventId, ConsumerName = consumerName }, transaction,
                cancellationToken: cancellationToken));
            await transaction.CommitAsync(cancellationToken);
        }
        else
        {
            await transaction.RollbackAsync(cancellationToken);
        }
        return result;
    }

    ValueTask<T?> IBrokerNativeJobInboxStore.ExecuteOnceAsync<T>(
        string queue, string messageId, Func<CancellationToken, ValueTask<T>> execute,
        Func<T, bool> shouldCommit, CancellationToken cancellationToken) where T : class =>
        ExecuteOnceAsync(Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(messageId))),
            "job:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(queue))),
            execute, shouldCommit, cancellationToken);

    private static void ValidateKey(string eventId, string consumerName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventId);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
    }
}
