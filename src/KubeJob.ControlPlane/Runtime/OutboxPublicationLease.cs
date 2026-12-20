namespace KubeJob.ControlPlane.Runtime;

/// <summary>
/// Maintains a publisher claim using short renewable store operations. A local
/// deadline cancels publication if the store cannot confirm renewed ownership.
/// Cancellation is cooperative; broker acceptance may still be ambiguous.
/// </summary>
public static class OutboxPublicationLease
{
    public static async ValueTask DispatchAsync(TimeSpan duration,
        Func<CancellationToken, ValueTask<bool>> renew,
        Func<CancellationToken, ValueTask> dispatch,
        CancellationToken cancellationToken)
    {
        using var ownership = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var stopRenewal = CancellationTokenSource.CreateLinkedTokenSource(ownership.Token);
        var timerLimit = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
        var deadline = duration < timerLimit ? duration : timerLimit;
        ownership.CancelAfter(deadline);
        var interval = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond,
            Math.Min(deadline.Ticks / 3, TimeSpan.FromSeconds(30).Ticks)));

        // Run independently of the potentially synchronous broker operation.
        var renewal = Task.Run(async () =>
        {
            try
            {
                using var timer = new PeriodicTimer(interval);
                while (await timer.WaitForNextTickAsync(stopRenewal.Token))
                {
                    if (!await renew(stopRenewal.Token))
                    {
                        await ownership.CancelAsync();
                        return;
                    }
                    ownership.CancelAfter(deadline);
                }
            }
            catch (OperationCanceledException) when (stopRenewal.IsCancellationRequested) { }
            catch
            {
                await ownership.CancelAsync();
            }
        });

        try
        {
            await dispatch(ownership.Token);
            ownership.Token.ThrowIfCancellationRequested();
        }
        finally
        {
            await stopRenewal.CancelAsync();
            await renewal;
        }
    }
}
