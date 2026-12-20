using Dapper;
using KubeJob.ControlPlane.Data;
using Npgsql;

namespace KubeJob.Storage.PostgreSQL.Data;

public sealed class DbInitializer : IStorageInitializer
{
    public const int CurrentSchemaVersion = 17;

    private readonly string _connectionString;

    public DbInitializer(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ArgumentNullException(nameof(connectionString));
        }

        _connectionString = connectionString;
    }

    public void Initialize()
    {
        using var connection = new NpgsqlConnection(_connectionString);
        connection.Open();
        connection.Execute(@"
            SELECT pg_advisory_lock(hashtextextended('kubejob.schema', 0));
            CREATE TABLE IF NOT EXISTS Kj2_SchemaMigrations (
                Version INTEGER PRIMARY KEY,
                AppliedAt TIMESTAMPTZ NOT NULL
            );");

        try
        {
            var appliedVersion = connection.ExecuteScalar<int?>(
                "SELECT MAX(Version) FROM Kj2_SchemaMigrations;");
            if (appliedVersion is null)
            {
                connection.Execute(@"
            CREATE SEQUENCE IF NOT EXISTS Kj2_JobRunOrderSequence;

            CREATE TABLE IF NOT EXISTS Kj2_JobRuns (
                Id VARCHAR(64) PRIMARY KEY,
                JobKey VARCHAR(300) NOT NULL,
                PayloadJson JSONB NOT NULL,
                Queue VARCHAR(100) NOT NULL,
                ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default',
                DeliveryProfile INTEGER NOT NULL DEFAULT 0,
                ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                TransportId VARCHAR(100),
                Priority INTEGER NOT NULL DEFAULT 0,
                Phase INTEGER NOT NULL,
                AvailableAt TIMESTAMPTZ NOT NULL,
                CreatedAt TIMESTAMPTZ NOT NULL,
                StartedAt TIMESTAMPTZ,
                CompletedAt TIMESTAMPTZ,
                AttemptCount INTEGER NOT NULL DEFAULT 0,
                MaxAttempts INTEGER NOT NULL,
                TimeoutSeconds INTEGER NOT NULL,
                RetryPolicyJson JSONB,
                IdempotencyKey VARCHAR(500),
                ConcurrencyKey VARCHAR(500),
                OrderingMode INTEGER NOT NULL DEFAULT 0,
                OrderingSequence BIGINT NOT NULL DEFAULT nextval('Kj2_JobRunOrderSequence'),
                ScheduleId VARCHAR(200),
                ScheduledFor TIMESTAMPTZ,
                CurrentAttemptId VARCHAR(64),
                CurrentWorkerId VARCHAR(200),
                CurrentSessionId VARCHAR(64),
                CancelRequested BOOLEAN NOT NULL DEFAULT FALSE,
                FailureCode VARCHAR(200),
                FailureMessage TEXT,
                FenceVersion BIGINT NOT NULL DEFAULT 0,
                Version BIGINT NOT NULL DEFAULT 0,
                CONSTRAINT CK_Kj2_JobRuns_MaxAttempts CHECK (MaxAttempts >= 1),
                CONSTRAINT CK_Kj2_JobRuns_Timeout CHECK (TimeoutSeconds >= 1),
                CONSTRAINT UQ_Kj2_JobRuns_Idempotency UNIQUE (IdempotencyKey)
            );

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_Claim
                ON Kj2_JobRuns (Queue, Priority DESC, AvailableAt, CreatedAt)
                WHERE Phase = 0 AND CancelRequested = FALSE;

            -- JobKey-aware companion to IX_Kj2_JobRuns_Claim: lets the broker
            -- claim query (Claiming.cs) satisfy Queue=ANY + JobKey=ANY with an
            -- index range scan per (Queue, JobKey) pair instead of fetching a
            -- wide Queue prefix and post-filtering on JobKey. Worker capability
            -- sets can be wide (32 queues × N capabilities) but the planner
            -- bitmap-ORs the per-pair ranges, which beats a queue-leading
            -- scan + JobKey filter at moderate backlog.
            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_ClaimByJobKey
                ON Kj2_JobRuns (Queue, JobKey, Priority DESC, AvailableAt, CreatedAt)
                WHERE Phase = 0 AND CancelRequested = FALSE;

            CREATE SEQUENCE IF NOT EXISTS Kj2_JobRunOrderSequence;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_RunningConcurrency
                ON Kj2_JobRuns (ConcurrencyKey)
                WHERE Phase = 1 AND ConcurrencyKey IS NOT NULL;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_KeyOrderedHead
                ON Kj2_JobRuns (Queue, ConcurrencyKey, OrderingSequence)
                WHERE OrderingMode = 1 AND Phase IN (0, 1) AND ConcurrencyKey IS NOT NULL;

            CREATE UNIQUE INDEX IF NOT EXISTS UQ_Kj2_JobRuns_ScheduleOccurrence
                ON Kj2_JobRuns (ScheduleId, ScheduledFor)
                WHERE ScheduleId IS NOT NULL AND ScheduledFor IS NOT NULL;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_ScheduleActive
                ON Kj2_JobRuns (ScheduleId, Phase)
                WHERE ScheduleId IS NOT NULL AND Phase IN (0, 1);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardRecent
                ON Kj2_JobRuns (CreatedAt DESC, Id DESC);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardPhase
                ON Kj2_JobRuns (Phase, CreatedAt DESC, Id DESC);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardQueue
                ON Kj2_JobRuns (Queue, CreatedAt DESC, Id DESC);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardActiveQueue
                ON Kj2_JobRuns (Queue, Phase, AvailableAt)
                WHERE Phase IN (0, 1);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardCompleted
                ON Kj2_JobRuns (CompletedAt DESC)
                WHERE CompletedAt IS NOT NULL;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_DashboardJobKey
                ON Kj2_JobRuns ((LOWER(JobKey)) text_pattern_ops);

            CREATE TABLE IF NOT EXISTS Kj2_JobAttempts (
                Id VARCHAR(64) PRIMARY KEY,
                RunId VARCHAR(64) NOT NULL REFERENCES Kj2_JobRuns(Id) ON DELETE CASCADE,
                AttemptNumber INTEGER NOT NULL,
                WorkerId VARCHAR(200) NOT NULL,
                SessionId VARCHAR(64) NOT NULL,
                SessionEpoch BIGINT NOT NULL,
                LeaseToken VARCHAR(64) NOT NULL,
                FenceVersion BIGINT NOT NULL,
                Phase INTEGER NOT NULL,
                ClaimedAt TIMESTAMPTZ NOT NULL,
                StartedAt TIMESTAMPTZ NOT NULL,
                LeaseExpiresAt TIMESTAMPTZ NOT NULL,
                CompletedAt TIMESTAMPTZ,
                FailureCode VARCHAR(200),
                FailureMessage TEXT,
                CONSTRAINT UQ_Kj2_JobAttempts_RunAttempt UNIQUE (RunId, AttemptNumber)
            );

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobAttempts_ExpiredLease
                ON Kj2_JobAttempts (LeaseExpiresAt)
                WHERE Phase = 0;

            DROP INDEX IF EXISTS IX_Kj2_JobAttempts_Run;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobAttempts_WorkerActive
                ON Kj2_JobAttempts (WorkerId, SessionId, SessionEpoch)
                WHERE Phase = 0;

            CREATE TABLE IF NOT EXISTS Kj2_CompletionIntents (
                AttemptId VARCHAR(64) PRIMARY KEY REFERENCES Kj2_JobAttempts(Id) ON DELETE CASCADE,
                RunId VARCHAR(64) NOT NULL,
                WorkerId VARCHAR(200) NOT NULL,
                SessionId VARCHAR(64) NOT NULL,
                SessionEpoch BIGINT NOT NULL,
                AttemptNumber INTEGER NOT NULL,
                LeaseToken VARCHAR(64) NOT NULL,
                FenceVersion BIGINT NOT NULL,
                Outcome INTEGER NOT NULL,
                FailureCode VARCHAR(200),
                FailureMessage TEXT,
                CreatedAt TIMESTAMPTZ NOT NULL,
                NextRetryAt TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
                RecoveryFailures INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS Kj2_CompletionReceipts (
                AttemptId VARCHAR(64) PRIMARY KEY REFERENCES Kj2_JobAttempts(Id) ON DELETE CASCADE,
                RequestJson JSONB NOT NULL,
                ResultPhase INTEGER NOT NULL,
                Requeued BOOLEAN NOT NULL
            );

            CREATE INDEX IF NOT EXISTS IX_Kj2_CompletionIntents_Retry
                ON Kj2_CompletionIntents (NextRetryAt, CreatedAt);

            CREATE INDEX IF NOT EXISTS IX_Kj2_CompletionIntents_Created
                ON Kj2_CompletionIntents (CreatedAt);

            CREATE TABLE IF NOT EXISTS Kj2_WorkerSessions (
                WorkerId VARCHAR(200) NOT NULL,
                SessionId VARCHAR(64) NOT NULL,
                Epoch BIGINT NOT NULL,
                BuildId VARCHAR(300),
                HostName VARCHAR(300),
                State INTEGER NOT NULL,
                MaxConcurrency INTEGER NOT NULL,
                AvailableSlots INTEGER NOT NULL,
                ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default',
                ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                Queues JSONB NOT NULL,
                Capabilities JSONB NOT NULL,
                Labels JSONB NOT NULL,
                StartedAt TIMESTAMPTZ NOT NULL,
                LastHeartbeatAt TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (WorkerId, SessionId),
                CONSTRAINT UQ_Kj2_WorkerSessions_Epoch UNIQUE (WorkerId, Epoch),
                CONSTRAINT CK_Kj2_WorkerSessions_Capacity CHECK (MaxConcurrency >= 1),
                CONSTRAINT CK_Kj2_WorkerSessions_Slots CHECK (AvailableSlots >= 0 AND AvailableSlots <= MaxConcurrency)
            );

            CREATE UNIQUE INDEX IF NOT EXISTS UQ_Kj2_WorkerSessions_Active
                ON Kj2_WorkerSessions (WorkerId) WHERE State IN (0, 1);

            CREATE INDEX IF NOT EXISTS IX_Kj2_WorkerSessions_Heartbeat
                ON Kj2_WorkerSessions (LastHeartbeatAt)
                WHERE State IN (0, 1);

            CREATE INDEX IF NOT EXISTS IX_Kj2_WorkerSessions_Dashboard
                ON Kj2_WorkerSessions (State, LastHeartbeatAt DESC, WorkerId, Epoch DESC);

            CREATE TABLE IF NOT EXISTS Kj2_JobSchedules (
                Id VARCHAR(200) PRIMARY KEY,
                JobKey VARCHAR(300) NOT NULL,
                PayloadJson JSONB NOT NULL,
                CronExpression VARCHAR(200) NOT NULL,
                TimeZoneId VARCHAR(200) NOT NULL,
                Queue VARCHAR(100) NOT NULL,
                ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default',
                DeliveryProfile INTEGER NOT NULL DEFAULT 1,
                ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                TransportId VARCHAR(100),
                OrderingMode INTEGER NOT NULL DEFAULT 0,
                Priority INTEGER NOT NULL DEFAULT 0,
                MisfirePolicy INTEGER NOT NULL,
                ConcurrencyPolicy INTEGER NOT NULL,
                MaxAttempts INTEGER NOT NULL,
                TimeoutSeconds INTEGER NOT NULL,
                ConcurrencyKey VARCHAR(500),
                RetryPolicyJson JSONB,
                Enabled BOOLEAN NOT NULL DEFAULT TRUE,
                NextFireAt TIMESTAMPTZ NOT NULL,
                LastFireAt TIMESTAMPTZ,
                ClaimToken VARCHAR(64),
                ClaimUntil TIMESTAMPTZ,
                CreatedAt TIMESTAMPTZ NOT NULL,
                UpdatedAt TIMESTAMPTZ NOT NULL,
                Version BIGINT NOT NULL DEFAULT 0,
                CONSTRAINT CK_Kj2_JobSchedules_MaxAttempts CHECK (MaxAttempts >= 1),
                CONSTRAINT CK_Kj2_JobSchedules_Timeout CHECK (TimeoutSeconds >= 1)
            );

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobSchedules_Due
                ON Kj2_JobSchedules (NextFireAt, Id)
                WHERE Enabled = TRUE;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobSchedules_Claim
                ON Kj2_JobSchedules (ClaimUntil)
                WHERE ClaimToken IS NOT NULL;

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobSchedules_Dashboard
                ON Kj2_JobSchedules (Enabled DESC, NextFireAt, Id);

            CREATE TABLE IF NOT EXISTS Kj2_Outbox (
                Id VARCHAR(64) PRIMARY KEY,
                Queue VARCHAR(100) NOT NULL,
                ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default',
                DeliveryProfile INTEGER NOT NULL DEFAULT 0,
                ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                TransportId VARCHAR(100),
                OrderingMode INTEGER NOT NULL DEFAULT 0,
                PartitionKey VARCHAR(500),
                EventType VARCHAR(100) NOT NULL,
                PayloadJson JSONB NOT NULL,
                State INTEGER NOT NULL,
                PublishAttempts INTEGER NOT NULL DEFAULT 0,
                AvailableAt TIMESTAMPTZ NOT NULL,
                CreatedAt TIMESTAMPTZ NOT NULL,
                PublishedAt TIMESTAMPTZ,
                ClaimToken VARCHAR(64),
                LastError TEXT
            );

            ALTER TABLE Kj2_Outbox
                ADD COLUMN IF NOT EXISTS ClaimToken VARCHAR(64);

            -- Lane partitioning (transport-level co-location of same-key runs)
            -- is additive: null resolves to lane 0, so existing rows need no
            -- backfill. The idempotent ALTER covers a table that already
            -- existed from a prior install without the column.
            ALTER TABLE Kj2_Outbox
                ADD COLUMN IF NOT EXISTS PartitionKey VARCHAR(500);

            CREATE INDEX IF NOT EXISTS IX_Kj2_Outbox_Pending
                ON Kj2_Outbox (AvailableAt, CreatedAt)
                WHERE State IN (0, 1, 3);

            CREATE INDEX IF NOT EXISTS IX_Kj2_Outbox_PublishedRetention
                ON Kj2_Outbox (PublishedAt, Id)
                WHERE State = 2 AND PublishedAt IS NOT NULL;

            CREATE TABLE IF NOT EXISTS Kj2_EventInbox (
                EventId VARCHAR(64) NOT NULL,
                ConsumerName VARCHAR(200) NOT NULL,
                ProcessedAt TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (EventId, ConsumerName)
            );

            CREATE INDEX IF NOT EXISTS IX_Kj2_EventInbox_ProcessedAt
                ON Kj2_EventInbox (ProcessedAt);

            CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_TerminalRetention
                ON Kj2_JobRuns (CompletedAt, Id)
                WHERE Phase IN (2, 3, 4, 5)
                  AND IdempotencyKey IS NULL
                  AND ScheduleId IS NULL;
        ");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (@Version, CURRENT_TIMESTAMP);",
                    new { Version = CurrentSchemaVersion });
            }
            if (appliedVersion < 2)
            {
                connection.Execute(@"
                    ALTER TABLE Kj2_JobRuns
                        ADD COLUMN IF NOT EXISTS DeliveryProfile INTEGER NOT NULL DEFAULT 0,
                        ADD COLUMN IF NOT EXISTS ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                        ADD COLUMN IF NOT EXISTS TransportId VARCHAR(100);
                    ALTER TABLE Kj2_Outbox
                        ADD COLUMN IF NOT EXISTS DeliveryProfile INTEGER NOT NULL DEFAULT 0,
                        ADD COLUMN IF NOT EXISTS ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                        ADD COLUMN IF NOT EXISTS TransportId VARCHAR(100);");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (2, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 3)
            {
                // v2 -> v3: add JobKey-leading partial claim index. CONCURRENTLY
                // is not supported inside an advisory-locked DDL block, but the
                // partial predicate (Phase=0 AND CancelRequested=FALSE) keeps
                // the index small, and PG can build it online-ish for an empty
                // or low-cardinality table; for high-cardinality tables a one-off
                // CREATE INDEX CONCURRENTLY outside this initializer is preferred.
                connection.Execute(@"
                    CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_ClaimByJobKey
                        ON Kj2_JobRuns (Queue, JobKey, Priority DESC, AvailableAt, CreatedAt)
                        WHERE Phase = 0 AND CancelRequested = FALSE;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (3, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 4)
            {
                connection.Execute(@"
                    CREATE SEQUENCE IF NOT EXISTS Kj2_JobRunOrderSequence;
                    ALTER TABLE Kj2_JobRuns
                        ADD COLUMN IF NOT EXISTS OrderingMode INTEGER NOT NULL DEFAULT 0,
                        ADD COLUMN IF NOT EXISTS OrderingSequence BIGINT;
                    ALTER TABLE Kj2_JobRuns
                        ALTER COLUMN OrderingSequence SET DEFAULT nextval('Kj2_JobRunOrderSequence');
                    UPDATE Kj2_JobRuns
                    SET OrderingSequence = nextval('Kj2_JobRunOrderSequence')
                    WHERE OrderingSequence IS NULL;
                    ALTER TABLE Kj2_JobRuns
                        ALTER COLUMN OrderingSequence SET NOT NULL;
                    CREATE INDEX IF NOT EXISTS IX_Kj2_JobRuns_KeyOrderedHead
                        ON Kj2_JobRuns (Queue, ConcurrencyKey, OrderingSequence)
                        WHERE OrderingMode = 1 AND Phase IN (0, 1) AND ConcurrencyKey IS NOT NULL;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (4, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 5)
            {
                // v4 -> v5: add the nullable Kj2_Outbox.PartitionKey column used
                // by transport-level execution lanes. Additive only: null
                // resolves to lane 0, so existing rows need no backfill.
                connection.Execute(@"
                    ALTER TABLE Kj2_Outbox
                        ADD COLUMN IF NOT EXISTS PartitionKey VARCHAR(500);");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (5, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 6)
            {
                // v5 -> v6: add the optional per-run retry policy.
                connection.Execute(@"
                    ALTER TABLE Kj2_JobRuns
                        ADD COLUMN IF NOT EXISTS RetryPolicyJson JSONB;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (6, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 7)
            {
                connection.Execute(@"
                    ALTER TABLE Kj2_WorkerSessions
                        ADD COLUMN IF NOT EXISTS ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default';");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (7, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 8)
            {
                connection.Execute(@"
                    ALTER TABLE Kj2_JobSchedules
                        ADD COLUMN IF NOT EXISTS DeliveryProfile INTEGER NOT NULL DEFAULT 1,
                        ADD COLUMN IF NOT EXISTS ConsumerGroup VARCHAR(200) NOT NULL DEFAULT 'default',
                        ADD COLUMN IF NOT EXISTS TransportId VARCHAR(100),
                        ADD COLUMN IF NOT EXISTS OrderingMode INTEGER NOT NULL DEFAULT 0;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (8, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 9)
            {
                connection.Execute(@"
                    ALTER TABLE Kj2_JobRuns
                        ADD COLUMN IF NOT EXISTS ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default';
                    ALTER TABLE Kj2_WorkerSessions
                        ADD COLUMN IF NOT EXISTS ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default';
                    ALTER TABLE Kj2_JobSchedules
                        ADD COLUMN IF NOT EXISTS ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default';
                    ALTER TABLE Kj2_Outbox
                        ADD COLUMN IF NOT EXISTS ExecutionLane VARCHAR(200) NOT NULL DEFAULT 'default';");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (9, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 10)
            {
                connection.Execute(@"
                    ALTER TABLE Kj2_Outbox
                        ADD COLUMN IF NOT EXISTS OrderingMode INTEGER NOT NULL DEFAULT 0;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (10, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 11)
            {
                // v10 -> v11: persist per-schedule concurrency and retry policy.
                connection.Execute(@"
                    ALTER TABLE Kj2_JobSchedules
                        ADD COLUMN IF NOT EXISTS ConcurrencyKey VARCHAR(500),
                        ADD COLUMN IF NOT EXISTS RetryPolicyJson JSONB;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (11, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 12)
            {
                // v11 -> v12: explicit lease fencing. The Run owns the
                // monotonic generation and each Attempt stores the generation
                // issued by its claim, making stale renewals/completions
                // rejectable even when an old worker resumes later.
                connection.Execute(@"
                    ALTER TABLE Kj2_JobRuns
                        ADD COLUMN IF NOT EXISTS FenceVersion BIGINT NOT NULL DEFAULT 0;
                    ALTER TABLE Kj2_JobAttempts
                        ADD COLUMN IF NOT EXISTS FenceVersion BIGINT NOT NULL DEFAULT 0;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (12, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 13)
            {
                // v12 -> v13: persist a completion intent before the
                // micro-batcher mutates Run/Attempt state. A restarted control
                // plane can replay an intent that was accepted before a crash.
                connection.Execute(@"
                    CREATE TABLE IF NOT EXISTS Kj2_CompletionIntents (
                        AttemptId VARCHAR(64) PRIMARY KEY REFERENCES Kj2_JobAttempts(Id) ON DELETE CASCADE,
                        RunId VARCHAR(64) NOT NULL,
                        WorkerId VARCHAR(200) NOT NULL,
                        SessionId VARCHAR(64) NOT NULL,
                        SessionEpoch BIGINT NOT NULL,
                        AttemptNumber INTEGER NOT NULL,
                        LeaseToken VARCHAR(64) NOT NULL,
                        FenceVersion BIGINT NOT NULL,
                        Outcome INTEGER NOT NULL,
                        FailureCode VARCHAR(200),
                        FailureMessage TEXT,
                        CreatedAt TIMESTAMPTZ NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS IX_Kj2_CompletionIntents_Created
                        ON Kj2_CompletionIntents (CreatedAt);");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (13, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 14)
            {
                // V2 removes workflow-style terminal actions and their lineage.
                connection.Execute(@"
                    DROP INDEX IF EXISTS IX_Kj2_JobRuns_ParentRelation;
                    ALTER TABLE Kj2_JobRuns
                        DROP COLUMN IF EXISTS ContinuationJson,
                        DROP COLUMN IF EXISTS CompensationJson,
                        DROP COLUMN IF EXISTS ParentRunId,
                        DROP COLUMN IF EXISTS RelationKind;
                    ALTER TABLE Kj2_JobSchedules
                        DROP COLUMN IF EXISTS ContinuationJson,
                        DROP COLUMN IF EXISTS CompensationJson;");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (14, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 15)
            {
                connection.Execute(@"
                    CREATE TABLE IF NOT EXISTS Kj2_EventInbox (
                        EventId VARCHAR(64) NOT NULL,
                        ConsumerName VARCHAR(200) NOT NULL,
                        ProcessedAt TIMESTAMPTZ NOT NULL,
                        PRIMARY KEY (EventId, ConsumerName)
                    );
                    CREATE INDEX IF NOT EXISTS IX_Kj2_EventInbox_ProcessedAt
                        ON Kj2_EventInbox (ProcessedAt);");
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (15, CURRENT_TIMESTAMP);");
            }
            if (appliedVersion < 16)
            {
                // Older v13 writers stored an intent without reserving the
                // attempt. Preserve only identities that still own the run.
                // Stop older control planes before applying this migration.
                using var transaction = connection.BeginTransaction();
                connection.Execute(@"
                    ALTER TABLE Kj2_CompletionIntents
                        ADD COLUMN IF NOT EXISTS NextRetryAt TIMESTAMPTZ NOT NULL DEFAULT '-infinity',
                        ADD COLUMN IF NOT EXISTS RecoveryFailures INTEGER NOT NULL DEFAULT 0;
                    CREATE INDEX IF NOT EXISTS IX_Kj2_CompletionIntents_Retry
                        ON Kj2_CompletionIntents (NextRetryAt, CreatedAt);
                    UPDATE Kj2_WorkerSessions older
                    SET State = 3, AvailableSlots = 0
                    WHERE older.State IN (0, 1)
                      AND EXISTS (
                          SELECT 1 FROM Kj2_WorkerSessions newer
                          WHERE newer.WorkerId = older.WorkerId
                            AND newer.State IN (0, 1)
                            AND newer.Epoch > older.Epoch);
                    CREATE UNIQUE INDEX IF NOT EXISTS UQ_Kj2_WorkerSessions_Active
                        ON Kj2_WorkerSessions (WorkerId) WHERE State IN (0, 1);
                    UPDATE Kj2_JobAttempts attempt
                    SET Phase = 8
                    FROM Kj2_CompletionIntents intent
                    JOIN Kj2_JobRuns run ON run.Id = intent.RunId
                    WHERE attempt.Id = intent.AttemptId
                      AND attempt.RunId = intent.RunId
                      AND attempt.WorkerId = intent.WorkerId
                      AND attempt.SessionId = intent.SessionId
                      AND attempt.SessionEpoch = intent.SessionEpoch
                      AND attempt.AttemptNumber = intent.AttemptNumber
                      AND attempt.LeaseToken = intent.LeaseToken
                      AND attempt.FenceVersion = intent.FenceVersion
                      AND attempt.Phase = 0
                      AND intent.CreatedAt < attempt.LeaseExpiresAt
                      AND intent.Outcome BETWEEN 0 AND 4
                      AND run.Phase = 1
                      AND run.CurrentAttemptId = intent.AttemptId
                      AND run.FenceVersion = intent.FenceVersion;",
                    transaction: transaction);
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (16, CURRENT_TIMESTAMP);",
                    transaction: transaction);
                transaction.Commit();
            }

            if (appliedVersion < 17)
            {
                using var transaction = connection.BeginTransaction();
                connection.Execute(@"
                    CREATE TABLE IF NOT EXISTS Kj2_CompletionReceipts (
                AttemptId VARCHAR(64) PRIMARY KEY REFERENCES Kj2_JobAttempts(Id) ON DELETE CASCADE,
                RequestJson JSONB NOT NULL,
                ResultPhase INTEGER NOT NULL,
                Requeued BOOLEAN NOT NULL
            );", transaction: transaction);
                connection.Execute(
                    "INSERT INTO Kj2_SchemaMigrations (Version, AppliedAt) VALUES (17, CURRENT_TIMESTAMP);",
                    transaction: transaction);
                transaction.Commit();
            }

            if (appliedVersion > CurrentSchemaVersion)
            {
                throw new InvalidOperationException(
                    $"Unsupported KubeJob schema version {appliedVersion}; application supports {CurrentSchemaVersion}.");
            }

            ValidateSchemaContract(connection);
        }
        finally
        {
            connection.Execute(
                "SELECT pg_advisory_unlock(hashtextextended('kubejob.schema', 0));");
        }
    }

    private static void ValidateSchemaContract(NpgsqlConnection connection)
    {
        var missing = connection.ExecuteScalar<string?>(@"
            SELECT string_agg(expected.table_name || '.' || expected.column_name, ', ' ORDER BY expected.table_name, expected.column_name)
            FROM (VALUES
                ('Kj2_JobRuns', 'Id'),
                ('Kj2_JobRuns', 'PayloadJson'),
                ('Kj2_JobRuns', 'ExecutionLane'),
                ('Kj2_JobRuns', 'CancelRequested'),
                ('Kj2_JobRuns', 'RetryPolicyJson'),
                ('Kj2_JobRuns', 'Version'),
                ('Kj2_JobRuns', 'FenceVersion'),
                ('Kj2_JobAttempts', 'RunId'),
                ('Kj2_JobAttempts', 'LeaseExpiresAt'),
                ('Kj2_JobAttempts', 'FenceVersion'),
                ('Kj2_CompletionIntents', 'AttemptId'),
                ('Kj2_CompletionIntents', 'FenceVersion'),
                ('Kj2_CompletionIntents', 'NextRetryAt'),
                ('Kj2_CompletionIntents', 'RecoveryFailures'),
                ('Kj2_CompletionReceipts', 'AttemptId'),
                ('Kj2_CompletionReceipts', 'RequestJson'),
                ('Kj2_CompletionReceipts', 'ResultPhase'),
                ('Kj2_CompletionReceipts', 'Requeued'),
                ('Kj2_WorkerSessions', 'Epoch'),
                ('Kj2_WorkerSessions', 'AvailableSlots'),
                ('Kj2_WorkerSessions', 'ExecutionLane'),
                ('Kj2_WorkerSessions', 'ConsumerGroup'),
                ('Kj2_JobSchedules', 'ClaimToken'),
                ('Kj2_JobSchedules', 'ExecutionLane'),
                ('Kj2_JobSchedules', 'ConsumerGroup'),
                ('Kj2_JobSchedules', 'OrderingMode'),
                ('Kj2_JobSchedules', 'ConcurrencyKey'),
                ('Kj2_JobSchedules', 'RetryPolicyJson'),
                ('Kj2_Outbox', 'EventType'),
                ('Kj2_Outbox', 'ExecutionLane'),
                ('Kj2_Outbox', 'OrderingMode'),
                ('Kj2_Outbox', 'ClaimToken'),
                ('Kj2_Outbox', 'PartitionKey'),
                ('Kj2_EventInbox', 'EventId'),
                ('Kj2_EventInbox', 'ConsumerName'),
                ('Kj2_EventInbox', 'ProcessedAt')) AS expected(table_name, column_name)
            LEFT JOIN information_schema.columns columns
                ON columns.table_schema = current_schema()
               AND lower(columns.table_name) = lower(expected.table_name)
               AND lower(columns.column_name) = lower(expected.column_name)
            WHERE columns.column_name IS NULL;");

        if (!string.IsNullOrWhiteSpace(missing))
        {
            throw new InvalidOperationException(
                $"KubeJob schema version {CurrentSchemaVersion} is missing required columns: {missing}.");
        }
    }
}
