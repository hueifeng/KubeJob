using Confluent.Kafka;
using FluentAssertions;
using KubeJob.Transport.Kafka;
using Microsoft.Extensions.Logging.Abstractions;

namespace KubeJob.Tests.Runtime;

public sealed class KafkaPartitionDispatcherTests
{
    [Fact]
    public async Task A_delayed_retry_does_not_occupy_the_only_handler_slot()
    {
        var dispatcher = new KafkaPartitionDispatcher(1, NullLogger.Instance);
        var retry = new ConsumeResult<string, byte[]>
        {
            Topic = "jobs.retry.1800s", Partition = new Partition(0), Offset = new Offset(0),
            Message = new Message<string, byte[]>
            {
                Headers = KafkaMessageHeaders.CopyWithNotBefore(null, DateTimeOffset.UtcNow.AddMinutes(20))
            }
        };
        var main = new ConsumeResult<string, byte[]> { Topic = "jobs", Partition = new Partition(0), Offset = new Offset(0) };
        var completed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var retryStarted = false;
        try
        {
            dispatcher.TryDispatch(retry, (_, _) =>
            {
                retryStarted = true;
                return Task.CompletedTask;
            }, CancellationToken.None).Should().BeTrue();
            dispatcher.TryDispatch(main, (_, _) =>
            {
                completed.TrySetResult();
                return Task.CompletedTask;
            }, CancellationToken.None).Should().BeTrue();
            await completed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            retryStarted.Should().BeFalse();
        }
        finally { dispatcher.Stop(); }
    }

    [Fact]
    public async Task Revoked_partition_cancels_old_work_and_can_be_reassigned()
    {
        var dispatcher = new KafkaPartitionDispatcher(1, NullLogger.Instance);
        var record = new ConsumeResult<string, byte[]>
        {
            Topic = "jobs",
            Partition = new Partition(0),
            Offset = new Offset(0)
        };
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reassigned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            dispatcher.TryDispatch(record, async (_, token) =>
            {
                started.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                }
                finally
                {
                    if (token.IsCancellationRequested)
                        canceled.TrySetResult();
                }
            }, CancellationToken.None).Should().BeTrue();

            await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            dispatcher.TryDispatch(record, (_, _) => Task.CompletedTask, CancellationToken.None).Should().BeFalse();

            dispatcher.Revoke([record.TopicPartition]);
            await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5));

            dispatcher.TryDispatch(record, (_, _) =>
            {
                reassigned.TrySetResult();
                return Task.CompletedTask;
            }, CancellationToken.None).Should().BeTrue();
            await reassigned.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            dispatcher.Stop();
        }
    }
}
