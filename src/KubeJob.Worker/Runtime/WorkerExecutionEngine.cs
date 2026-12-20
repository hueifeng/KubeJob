using System.Diagnostics;
using System.Text.Json;
using KubeJob.Core.Execution;
using KubeJob.Core.Runtime;
using KubeJob.Worker.Telemetry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace KubeJob.Worker.Runtime;

/// <summary>
/// Transport-neutral input for one handler execution. Runtime coordinators
/// translate their delivery model (PostgreSQL claim, broker message, etc.)
/// into this request and remain responsible for ACK/completion semantics.
/// </summary>
public sealed record WorkerExecutionRequest(
    string RunId,
    string AttemptId,
    int AttemptNumber,
    string JobKey,
    string PayloadJson,
    int TimeoutSeconds,
    WorkerExecutionInfo Worker,
    CancellationToken AttemptCancellationToken,
    CancellationToken WorkerStoppingToken,
    int? ConsumerIndex = null,
    string? LeaseToken = null,
    long FenceVersion = 0)
{
    public string? IdempotencyKey { get; init; }
}

/// <summary>
/// Normalized handler result. It intentionally contains no lease, database,
/// broker ACK, or retry-queue decisions; those belong to the runtime coordinator.
/// </summary>
public sealed record WorkerExecutionResult(
    JobAttemptOutcome Outcome,
    string? FailureCode = null,
    string? FailureMessage = null);

/// <summary>
/// Executes typed KubeJob handlers through the shared DI/middleware pipeline.
/// The engine does not make lease, broker ACK, or completion decisions; it only
/// exposes managed lease identity to handlers through the execution context.
/// </summary>
public interface IWorkerExecutionEngine
{
    ValueTask<WorkerExecutionResult> ExecuteAsync(WorkerExecutionRequest request);
}

public sealed class WorkerExecutionEngine : IWorkerExecutionEngine
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly JobHandlerRegistry _registry;
    private readonly KubeJobWorkerMetrics? _metrics;
    private readonly ILogger _logger;
    private readonly JobExecutionPipelineBuilder? _pipelineBuilder;

    public WorkerExecutionEngine(
        IServiceScopeFactory scopeFactory,
        JobHandlerRegistry registry,
        ILogger logger,
        KubeJobWorkerMetrics? metrics = null,
        JobExecutionPipelineBuilder? pipelineBuilder = null)
    {
        _scopeFactory = scopeFactory;
        _registry = registry;
        _logger = logger;
        _metrics = metrics;
        _pipelineBuilder = pipelineBuilder;
    }

    public async ValueTask<WorkerExecutionResult> ExecuteAsync(WorkerExecutionRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var handlerStartedAt = 0L;
        try
        {
            if (!_registry.TryGet(request.JobKey, out var handler))
            {
                return new WorkerExecutionResult(
                    JobAttemptOutcome.PermanentFailure,
                    "handler_not_registered",
                    $"Worker does not contain a handler for '{request.JobKey}'.");
            }

            using var scope = _scopeFactory.CreateScope();
            using var timeoutSource = new CancellationTokenSource(TimeSpan.FromSeconds(request.TimeoutSeconds));
            using var executionSource = CancellationTokenSource.CreateLinkedTokenSource(
                request.WorkerStoppingToken,
                request.AttemptCancellationToken,
                timeoutSource.Token);

            var context = new JobExecutionContext
            {
                RunId = request.RunId,
                AttemptId = request.AttemptId,
                IdempotencyKey = request.IdempotencyKey,
                AttemptNumber = request.AttemptNumber,
                LeaseToken = request.LeaseToken,
                FenceVersion = request.FenceVersion,
                StartedAt = DateTimeOffset.UtcNow,
                CancellationToken = executionSource.Token,
                ServiceProvider = scope.ServiceProvider,
                Worker = request.Worker
            };

            context.Items["_JobKey"] = request.JobKey;

            if (request.ConsumerIndex is int consumerIndex)
            {
                _logger.LogInformation(
                    "Consumer {ConsumerIndex} executing job {RunId} attempt {AttemptNumber} ({JobKey})",
                    consumerIndex,
                    request.RunId,
                    request.AttemptNumber,
                    request.JobKey);
            }
            else
            {
                _logger.LogInformation(
                    "Executing job {RunId} attempt {AttemptNumber} ({JobKey})",
                    request.RunId,
                    request.AttemptNumber,
                    request.JobKey);
            }

            var handlerTerminal = new JobExecutionDelegate(async ctx =>
            {
                await handler.InvokeAsync(
                    ctx.ServiceProvider,
                    request.PayloadJson,
                    ctx,
                    ctx.CancellationToken);
            });

            var pipeline = _pipelineBuilder is not null
                ? _pipelineBuilder.Build(handlerTerminal)
                : handlerTerminal;

            handlerStartedAt = _metrics?.IsHandlerDurationEnabled == true
                ? Stopwatch.GetTimestamp()
                : 0L;
            await pipeline(context);

            // Cancellation tokens are cooperative, but the runtime deadline is
            // authoritative. A handler that ignores cancellation and returns
            // after its timeout must never be reported as Succeeded.
            if (request.AttemptCancellationToken.IsCancellationRequested)
            {
                RecordHandlerDuration(handlerStartedAt, "canceled");
                return new WorkerExecutionResult(
                    JobAttemptOutcome.Canceled,
                    "canceled",
                    "Execution was canceled by the control plane, worker drain, or session fencing.");
            }

            if (timeoutSource.IsCancellationRequested)
            {
                RecordHandlerDuration(handlerStartedAt, "timed_out");
                return new WorkerExecutionResult(
                    JobAttemptOutcome.TimedOut,
                    "timeout",
                    $"Execution exceeded its {request.TimeoutSeconds} second timeout.");
            }

            if (context.Outcome.HasValue)
            {
                RecordHandlerDuration(handlerStartedAt, context.Outcome.Value switch
                {
                    JobAttemptOutcome.PermanentFailure => "payload_invalid",
                    JobAttemptOutcome.TimedOut => "timed_out",
                    JobAttemptOutcome.Canceled => "canceled",
                    _ => "failed"
                });

                return new WorkerExecutionResult(
                    context.Outcome.Value,
                    context.FailureCode ?? "middleware_override",
                    context.FailureMessage ?? "Outcome set by execution middleware.");
            }

            RecordHandlerDuration(handlerStartedAt, "succeeded");
            return new WorkerExecutionResult(JobAttemptOutcome.Succeeded);
        }
        catch (OperationCanceledException) when (request.AttemptCancellationToken.IsCancellationRequested)
        {
            RecordHandlerDuration(handlerStartedAt, "canceled");
            return new WorkerExecutionResult(
                JobAttemptOutcome.Canceled,
                "canceled",
                "Execution was canceled by the control plane, worker drain, or session fencing.");
        }
        catch (OperationCanceledException) when (!request.WorkerStoppingToken.IsCancellationRequested)
        {
            RecordHandlerDuration(handlerStartedAt, "timed_out");
            return new WorkerExecutionResult(
                JobAttemptOutcome.TimedOut,
                "timeout",
                $"Execution exceeded its {request.TimeoutSeconds} second timeout.");
        }
        catch (JsonException ex)
        {
            RecordHandlerDuration(handlerStartedAt, "payload_invalid");
            return new WorkerExecutionResult(
                JobAttemptOutcome.PermanentFailure,
                "payload_invalid",
                ex.Message);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "KubeJob attempt {AttemptId} failed", request.AttemptId);
            RecordHandlerDuration(handlerStartedAt, "failed");
            return new WorkerExecutionResult(
                JobAttemptOutcome.RetryableFailure,
                "handler_exception",
                ex.ToString());
        }
    }

    private void RecordHandlerDuration(long startedAt, string outcome)
    {
        if (startedAt != 0)
        {
            _metrics?.HandlerCompleted(Stopwatch.GetElapsedTime(startedAt), outcome);
        }
    }
}
