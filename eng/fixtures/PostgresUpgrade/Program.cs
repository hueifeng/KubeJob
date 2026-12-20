using System.Text.Json;
using KubeJob.ControlPlane.Runtime;
using KubeJob.Core.Client;
using KubeJob.Core.Runtime;
using KubeJob.Storage.PostgreSQL.Data;
using KubeJob.Storage.PostgreSQL.Runtime;
using Npgsql;

var cancellationToken = CancellationToken.None;
var mode = args[0];
var database = args[1];
Check(database.StartsWith("kubejob_upgrade_") && Guid.TryParseExact(database[16..], "N", out _),
    "Expected a disposable database name.");
var configured = Environment.GetEnvironmentVariable("KUBEJOB_TEST_POSTGRES")
    ?? throw new InvalidOperationException("KUBEJOB_TEST_POSTGRES must point to an isolated test server.");
var connectionString = new NpgsqlConnectionStringBuilder(configured)
{
    Database = database,
    Pooling = false
};

if (mode is "create" or "drop")
{
    connectionString.Database = "postgres";
    await using var connection = new NpgsqlConnection(connectionString.ConnectionString);
    await connection.OpenAsync(cancellationToken);
    await using var command = connection.CreateCommand();
    command.CommandText = mode == "create"
        ? $"CREATE DATABASE \"{database}\""
        : $"DROP DATABASE \"{database}\"";
    await command.ExecuteNonQueryAsync(cancellationToken);
    return;
}

var retryPolicy = new RetryPolicy(BackoffStrategy.Fixed, TimeSpan.Zero, TimeSpan.Zero);
await using var dataSource = NpgsqlDataSource.Create(connectionString.ConnectionString);
var store = new PostgreSqlJobRuntimeStore(dataSource);
var statePath = args[2];

switch (mode)
{
    case "seed":
        Check(DbInitializer.CurrentSchemaVersion == 15, "Seeder must be built from the V15 source.");
        new DbInitializer(connectionString.ConnectionString).Initialize();
        Check(await ReadSchemaVersionAsync() == 15, "Seeder did not create a V15 schema.");

        var pending = await ClaimAsync("upgrade-pending");
        var abandoned = await ClaimAsync("upgrade-abandoned");
        var completed = await ClaimAsync("upgrade-completed");
        Check(await store.PersistAsync(completed, cancellationToken), "V15 did not persist the completed job.");
        Check((await store.FinalizeAsync(completed, retryPolicy, cancellationToken)).Accepted,
            "V15 did not finish the completed job.");
        Check(await store.PersistAsync(pending, cancellationToken), "V15 did not persist the pending completion.");
        await ExpireLeasesAsync(pending.AttemptId, abandoned.AttemptId);
        await File.WriteAllTextAsync(statePath, JsonSerializer.Serialize(
            new SeedState(pending, abandoned.RunId, completed.RunId)), cancellationToken);
        Console.WriteLine("V15 seeded a pending completion, an abandoned lease, and a finished job.");
        break;

    case "verify":
        Check(DbInitializer.CurrentSchemaVersion >= 17, "Verifier must support at least V17.");
        Check(await ReadSchemaVersionAsync() == 15, "Verifier did not start from the V15 schema.");
        new DbInitializer(connectionString.ConnectionString).Initialize();
        Check(await ReadSchemaVersionAsync() == DbInitializer.CurrentSchemaVersion, "Upgrade did not finish.");
        var state = JsonSerializer.Deserialize<SeedState>(await File.ReadAllTextAsync(statePath, cancellationToken))
            ?? throw new InvalidOperationException("Missing V15 seed state.");

        Check(await store.RequeueExpiredLeasesAsync(
            DateTimeOffset.UtcNow, retryPolicy, 10, cancellationToken) == 1,
            "The reaper must recover only the abandoned lease, not the reserved completion.");
        await CheckPhaseAsync(state.AbandonedRunId, JobPhase.Pending);
        await CheckPhaseAsync(state.CompletedRunId, JobPhase.Succeeded);
        var request = (await store.GetPendingAsync(10, cancellationToken)).Single();
        Check(request == state.Pending, "Recovered completion does not match the original V15 request.");
        var first = await store.FinalizeAsync(request, retryPolicy, cancellationToken);
        Check(first == new CompleteAttemptResponse(true, JobPhase.Succeeded, false),
            "Failed to finalize the recovered completion.");

        // Use a separate store so the retry must read the persisted receipt.
        await using (var replaySource = NpgsqlDataSource.Create(connectionString.ConnectionString))
        {
            var replayStore = new PostgreSqlJobRuntimeStore(replaySource);
            Check(await replayStore.FinalizeAsync(request, retryPolicy, cancellationToken) == first,
                "An exact replay must return the original receipt.");
            var conflict = request with { Outcome = JobAttemptOutcome.PermanentFailure };
            Check((await replayStore.FinalizeAsync(conflict, retryPolicy, cancellationToken))
                == new CompleteAttemptResponse(false, JobPhase.Succeeded, false, "conflicting_completion_receipt"),
                "A conflicting result must not reuse the receipt.");
        }

        await CheckPhaseAsync(request.RunId, JobPhase.Succeeded);
        Check((await store.GetAttemptsAsync(request.RunId, cancellationToken)).Count == 1,
            "The recovered job must retain exactly one attempt.");
        Check((await store.GetPendingAsync(10, cancellationToken)).Count == 0,
            "The finalized intent must not be recovered again.");
        Console.WriteLine($"V15 → V{DbInitializer.CurrentSchemaVersion} upgrade, recovery and receipt replay passed.");
        break;

    default:
        throw new ArgumentException($"Unknown mode: {mode}");
}

async Task<CompleteAttemptRequest> ClaimAsync(string id)
{
    const string jobKey = "upgrade.job";
    const string queue = "default";
    var run = (await store.SubmitAsync(new SubmitJobCommand(
        jobKey, "{}", queue, 0, DateTimeOffset.UtcNow, id, null, 3, 60), cancellationToken)).Run;
    var worker = await store.RegisterAsync(new RegisterWorkerSessionRequest(
        id, id + "-session", "upgrade-probe", "localhost", 1, [queue], [jobKey],
        new Dictionary<string, string>(), "default", "default"), cancellationToken);
    var claim = (await store.ClaimAsync(new ClaimJobsRequest(
        worker.WorkerId, worker.SessionId, worker.Epoch, 1, [queue], [jobKey],
        RunIds: [run.Id]), TimeSpan.FromMinutes(1), 1, cancellationToken)).Single();
    return new CompleteAttemptRequest(worker.WorkerId, worker.SessionId, worker.Epoch,
        claim.RunId, claim.AttemptId, claim.AttemptNumber, claim.LeaseToken,
        JobAttemptOutcome.Succeeded, FenceVersion: claim.FenceVersion);
}

async Task ExpireLeasesAsync(string pendingAttemptId, string abandonedAttemptId)
{
    // Age only the lease timestamps. The reaper uses PostgreSQL's clock,
    // and every state transition above must come from the real V15 writer.
    await using var command = dataSource.CreateCommand("""
        UPDATE Kj2_JobAttempts
        SET LeaseExpiresAt = clock_timestamp() - INTERVAL '1 second'
        WHERE Id = ANY(@attemptIds)
        """);
    command.Parameters.AddWithValue("attemptIds", new[] { pendingAttemptId, abandonedAttemptId });
    Check(await command.ExecuteNonQueryAsync(cancellationToken) == 2, "Expected both leases to age.");
}

async Task<int> ReadSchemaVersionAsync()
{
    await using var command = dataSource.CreateCommand("SELECT MAX(Version) FROM Kj2_SchemaMigrations");
    return Convert.ToInt32(await command.ExecuteScalarAsync(cancellationToken));
}

async Task CheckPhaseAsync(string runId, JobPhase phase)
{
    Check((await store.GetRunAsync(runId, cancellationToken))?.Phase == phase,
        $"Expected run {runId} to be {phase}.");
}

static void Check(bool condition, string message)
{
    if (!condition)
    {
        throw new InvalidOperationException(message);
    }
}

internal sealed record SeedState(CompleteAttemptRequest Pending, string AbandonedRunId, string CompletedRunId);
