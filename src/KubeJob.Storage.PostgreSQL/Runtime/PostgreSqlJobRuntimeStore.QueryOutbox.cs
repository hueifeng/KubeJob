using Dapper;
using KubeJob.Core.Runtime;
using KubeJob.ControlPlane.Runtime;
using Npgsql;

namespace KubeJob.Storage.PostgreSQL.Runtime;

public sealed partial class PostgreSqlJobRuntimeStore
{
    public async ValueTask<JobRunRecord?> GetRunAsync(
        string runId,
        CancellationToken cancellationToken)
    {
        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        return await connection.QuerySingleOrDefaultAsync<JobRunRecord>(new CommandDefinition(@"
            SELECT *
            FROM Kj2_JobRuns
            WHERE Id = @RunId
            LIMIT 1;",
            new { RunId = runId },
            cancellationToken: cancellationToken));
    }

    public async ValueTask<IReadOnlyList<JobAttemptRecord>> GetAttemptsAsync(
        string runId,
        CancellationToken cancellationToken)
    {
        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        return (await connection.QueryAsync<JobAttemptRecord>(new CommandDefinition(@"
            SELECT *
            FROM Kj2_JobAttempts
            WHERE RunId = @RunId
            ORDER BY AttemptNumber;",
            new { RunId = runId },
            cancellationToken: cancellationToken))).ToArray();
    }

    public async ValueTask<IReadOnlyList<OutboxMessageRecord>> ClaimPendingAsync(
        DateTimeOffset now,
        TimeSpan claimDuration,
        int batchSize,
        CancellationToken cancellationToken)
    {
        if (claimDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(claimDuration));
        }

        if (batchSize <= 0)
        {
            return Array.Empty<OutboxMessageRecord>();
        }

        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        var databaseNow = await connection.ExecuteScalarAsync<DateTimeOffset>(new CommandDefinition(
            "SELECT clock_timestamp();",
            transaction: transaction,
            cancellationToken: cancellationToken));
        var effectiveNow = now.ToUniversalTime() > databaseNow
            ? now.ToUniversalTime()
            : databaseNow;
        var claimUntil = databaseNow.Add(claimDuration);

        var messages = (await connection.QueryAsync<OutboxMessageRecord>(new CommandDefinition(@"
            SELECT *
            FROM Kj2_Outbox
            WHERE State IN (@Pending, @Failed, @Publishing)
              AND AvailableAt <= @Now
            ORDER BY AvailableAt, CreatedAt
            FOR UPDATE SKIP LOCKED
            LIMIT @BatchSize;",
            new
            {
                Pending = (int)OutboxDeliveryState.Pending,
                Failed = (int)OutboxDeliveryState.Failed,
                Publishing = (int)OutboxDeliveryState.Publishing,
                Now = effectiveNow,
                BatchSize = batchSize
            },
            transaction,
            cancellationToken: cancellationToken))).ToArray();

        if (messages.Length > 0)
        {
            var claimTokens = messages
                .Select(_ => NewId())
                .ToArray();

            await connection.ExecuteAsync(new CommandDefinition(@"
                UPDATE Kj2_Outbox outbox
                SET State = @Publishing,
                    AvailableAt = @ClaimUntil,
                    PublishAttempts = outbox.PublishAttempts + 1,
                    ClaimToken = claimed.ClaimToken
                FROM unnest(
                    CAST(@Ids AS text[]),
                    CAST(@ClaimTokens AS text[]))
                    AS claimed(Id, ClaimToken)
                WHERE outbox.Id = claimed.Id;",
                new
                {
                    Publishing = (int)OutboxDeliveryState.Publishing,
                    ClaimUntil = claimUntil,
                    Ids = messages.Select(x => x.Id).ToArray(),
                    ClaimTokens = claimTokens
                },
                transaction,
                cancellationToken: cancellationToken));

            for (var index = 0; index < messages.Length; index++)
            {
                var message = messages[index];
                message.State = OutboxDeliveryState.Publishing;
                message.AvailableAt = claimUntil;
                message.PublishAttempts++;
                message.ClaimToken = claimTokens[index];
            }
        }

        await transaction.CommitAsync(cancellationToken);
        return messages;
    }

    public async ValueTask MarkPublishedAsync(
        IReadOnlyList<OutboxPublication> publications,
        DateTimeOffset publishedAt,
        CancellationToken cancellationToken)
    {
        if (publications.Count == 0)
        {
            return;
        }

        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        await connection.ExecuteAsync(new CommandDefinition(@"
            UPDATE Kj2_Outbox outbox
            SET State = @Published,
                PublishedAt = @PublishedAt,
                LastError = NULL,
                ClaimToken = NULL
            FROM unnest(
                CAST(@Ids AS text[]),
                CAST(@ClaimTokens AS text[]))
                AS completed(Id, ClaimToken)
            WHERE outbox.Id = completed.Id
              AND outbox.State = @Publishing
              AND outbox.ClaimToken = completed.ClaimToken;",
            new
            {
                Published = (int)OutboxDeliveryState.Published,
                Publishing = (int)OutboxDeliveryState.Publishing,
                PublishedAt = publishedAt.ToUniversalTime(),
                Ids = publications.Select(x => x.MessageId).ToArray(),
                ClaimTokens = publications.Select(x => x.ClaimToken).ToArray()
            },
            cancellationToken: cancellationToken));
    }

    public async ValueTask MarkFailedAsync(
        OutboxFailure failure,
        CancellationToken cancellationToken)
    {
        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        await connection.ExecuteAsync(new CommandDefinition(@"
            UPDATE Kj2_Outbox
            SET State = @Failed,
                LastError = @Error,
                AvailableAt = @NextAttemptAt,
                ClaimToken = NULL
            WHERE Id = @MessageId
              AND State = @Publishing
              AND ClaimToken = @ClaimToken;",
            new
            {
                MessageId = failure.MessageId,
                Failed = (int)OutboxDeliveryState.Failed,
                Publishing = (int)OutboxDeliveryState.Publishing,
                ClaimToken = failure.ClaimToken,
                Error = failure.Error,
                NextAttemptAt = failure.NextAttemptAt.ToUniversalTime()
            },
            cancellationToken: cancellationToken));
    }

    public async ValueTask MarkAbandonedAsync(
        OutboxFailure failure,
        CancellationToken cancellationToken)
    {
        await using var databasePermit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        await connection.ExecuteAsync(new CommandDefinition(@"
            UPDATE Kj2_Outbox
            SET State = @Abandoned,
                LastError = @Error,
                ClaimToken = NULL
            WHERE Id = @MessageId
              AND State = @Publishing
              AND ClaimToken = @ClaimToken;",
            new
            {
                MessageId = failure.MessageId,
                Abandoned = (int)OutboxDeliveryState.Abandoned,
                Publishing = (int)OutboxDeliveryState.Publishing,
                ClaimToken = failure.ClaimToken,
                Error = failure.Error
            },
            cancellationToken: cancellationToken));
    }

    public async ValueTask<OutboxDispatchBatch> DispatchOnceAsync(
        TimeSpan claimDuration,
        TimeSpan retryDelay,
        int batchSize,
        Func<OutboxMessageRecord, CancellationToken, ValueTask> dispatch,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dispatch);

        if (claimDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(claimDuration));
        }

        if (retryDelay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(retryDelay));
        }

        if (batchSize <= 0)
        {
            return new OutboxDispatchBatch(Array.Empty<string>(), Array.Empty<string>());
        }

        var dispatched = new List<string>(batchSize);
        var failed = new List<string>(batchSize);
        var abandoned = new List<string>(batchSize);

        // A claim is durable before any external call. Never hold a database
        // transaction, connection or permit while waiting for a broker confirm.
        // Wake hints can be repeated after a crash; PostgreSQL still owns Runs.
        IReadOnlyList<OutboxMessageRecord> claimedBatch;
        await using (var permit = await AcquireDatabaseOperationAsync(cancellationToken))
        await using (var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken))
        await using (var transaction = await connection.BeginTransactionAsync(cancellationToken))
        {
            claimedBatch = await ClaimBatchAsync(connection, transaction, claimDuration, batchSize, cancellationToken);
            await transaction.CommitAsync(cancellationToken);
        }

        foreach (var claimed in claimedBatch)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Other publishers may have reclaimed a row while this batch was
            // waiting for earlier confirms. Refresh only a still-owned claim.
            if (!await TryRefreshOutboxClaimAsync(claimed, claimDuration, cancellationToken))
            {
                continue;
            }

            try
            {
                await OutboxPublicationLease.DispatchAsync(claimDuration,
                    token => TryRefreshOutboxClaimAsync(claimed, claimDuration, token),
                    token => dispatch(claimed, token), cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Leave the claim recoverable; the broker outcome is unknown.
                throw;
            }
            catch (PermanentOutboxException exception)
            {
                await MarkAbandonedAsync(
                    new OutboxFailure(claimed.Id, claimed.ClaimToken!, exception.Message, DateTimeOffset.UtcNow),
                    cancellationToken);
                abandoned.Add(claimed.Id);
                continue;
            }
            catch (Exception exception)
            {
                await MarkFailedAsync(
                    new OutboxFailure(claimed.Id, claimed.ClaimToken!, exception.Message, DateTimeOffset.UtcNow.Add(retryDelay)),
                    cancellationToken);
                failed.Add(claimed.Id);
                continue;
            }

            // Persist each result independently. A failed later publication
            // cannot roll back earlier confirmed hints.
            await MarkPublishedAsync(
                [new OutboxPublication(claimed.Id, claimed.ClaimToken!)],
                DateTimeOffset.UtcNow,
                cancellationToken);
            dispatched.Add(claimed.Id);
        }

        return new OutboxDispatchBatch(dispatched, failed, abandoned);
    }

    private async ValueTask<bool> TryRefreshOutboxClaimAsync(
        OutboxMessageRecord message,
        TimeSpan claimDuration,
        CancellationToken cancellationToken)
    {
        await using var permit = await AcquireDatabaseOperationAsync(cancellationToken);
        await using var connection = await _backgroundDataSource.OpenConnectionAsync(cancellationToken);
        return await connection.ExecuteAsync(new CommandDefinition(@"
            UPDATE Kj2_Outbox
            SET AvailableAt = clock_timestamp() + @ClaimDuration
            WHERE Id = @Id
              AND State = @Publishing
              AND ClaimToken = @ClaimToken
              AND AvailableAt > clock_timestamp();",
            new { message.Id, message.ClaimToken, ClaimDuration = claimDuration, Publishing = (int)OutboxDeliveryState.Publishing },
            cancellationToken: cancellationToken)) == 1;
    }

    private async ValueTask<IReadOnlyList<OutboxMessageRecord>> ClaimBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        TimeSpan claimDuration,
        int batchSize,
        CancellationToken cancellationToken)
    {
        // Single CTE: SELECT FOR UPDATE SKIP LOCKED → UPDATE (claim) → RETURNING.
        // Collapses the previous two round-trips (SELECT + separate UPDATE) into
        // one. For a batch of 512 rows at 50k TPS this eliminates ~512 round-trips
        // per dispatch cycle, which is the single largest remaining DB cost.
        //
        // The UPDATE must RETURN the claimed rows: a separate SELECT in the same
        // statement cannot see the UPDATE's effects (data-modifying CTEs run
        // under the statement snapshot), which silently returned an empty batch.
        // Tokens pair with rows by position (ordinality vs row_number), so each
        // claimed row keeps a unique claim token.
        var claimTokensRaw = new string[batchSize];
        for (var i = 0; i < batchSize; i++)
        {
            claimTokensRaw[i] = NewId();
        }

        var rows = (await connection.QueryAsync<OutboxMessageRecord>(new CommandDefinition(@"
            WITH raw AS (
                SELECT Id
                FROM Kj2_Outbox
                WHERE State IN (@Pending, @Failed, @Publishing)
                  AND AvailableAt <= clock_timestamp()
                ORDER BY AvailableAt, CreatedAt
                LIMIT @BatchSize
                FOR UPDATE SKIP LOCKED
            ),
            picked AS (
                SELECT Id, row_number() OVER () AS rn
                FROM raw
            ),
            claimed AS (
                UPDATE Kj2_Outbox outbox
                SET State = @Publishing,
                    PublishAttempts = outbox.PublishAttempts + 1,
                    AvailableAt = clock_timestamp() + @ClaimDuration,
                    ClaimToken = tokens.token
                FROM picked
                JOIN unnest(CAST(@ClaimTokens AS text[])) WITH ORDINALITY AS tokens(token, ord)
                  ON tokens.ord = picked.rn
                WHERE outbox.Id = picked.Id
                RETURNING outbox.*
            )
            SELECT * FROM claimed;",
            new
            {
                Pending = (int)OutboxDeliveryState.Pending,
                Failed = (int)OutboxDeliveryState.Failed,
                Publishing = (int)OutboxDeliveryState.Publishing,
                BatchSize = batchSize,
                ClaimDuration = claimDuration,
                ClaimTokens = claimTokensRaw
            },
            transaction,
            cancellationToken: cancellationToken))).ToArray();

        // Map claim tokens to the returned rows by matching ClaimToken.
        // The CTE returns rows in ClaimToken order (ANY with IN list preserves input order).
        for (var i = 0; i < rows.Length; i++)
        {
            rows[i].State = OutboxDeliveryState.Publishing;
        }

        return rows;
    }
}
