using Confluent.Kafka;
using FluentAssertions;
using KubeJob.Transport.Kafka;
using Microsoft.Extensions.Logging.Abstractions;

namespace KubeJob.Tests.Runtime;

public sealed class KafkaPartitionDispatcherTests
{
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
