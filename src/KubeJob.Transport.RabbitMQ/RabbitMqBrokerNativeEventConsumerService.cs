using System.Text.Json;
using KubeJob.Core.Events;
using KubeJob.Worker.Options;
using KubeJob.Worker.Runtime;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace KubeJob.Transport.RabbitMQ;

/// <summary>
/// RabbitMQ Event Runtime. The fixed log, data, and notify queues receive
/// independent copies from the shared business exchange. All replicas bound to
/// the same capability queue compete for deliveries.
/// </summary>
public sealed class RabbitMqBrokerNativeEventConsumerService : BackgroundService
{
    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);

    private readonly RabbitMqBrokerNativeOptions _options;
    private readonly KubeJobWorkerOptions _worker;
    private readonly BrokerNativeEventProcessor _processor;
    private readonly IEventInboxStore _inbox;
    private readonly ILogger<RabbitMqBrokerNativeEventConsumerService> _logger;
    private readonly SubscriptionGroup[] _groups;
    private readonly SemaphoreSlim _executionSlots;

    public RabbitMqBrokerNativeEventConsumerService(
        IOptions<RabbitMqBrokerNativeOptions> options,
        IOptions<KubeJobWorkerOptions> worker,
        BrokerNativeEventProcessor processor,
        IEventInboxStore inbox,
        IEnumerable<EventSubscriptionDefinition> subscriptions,
        ILogger<RabbitMqBrokerNativeEventConsumerService> logger)
    {
        _options = options.Value;
        _worker = worker.Value;
        _processor = processor;
        _inbox = inbox;
        _logger = logger;
        _options.Validate();
        _worker.ValidateEventWorker();

        _groups = subscriptions
            .GroupBy(
                item => item.Subscription,
                item => item)
            .Select(group => CreateGroup(group.Key, group))
            .ToArray();

        if (_groups.Length == 0)
        {
            throw new InvalidOperationException(
                "RabbitMQ Event consumer requires at least one AddKubeJobEventHandler subscription.");
        }

        _executionSlots = new SemaphoreSlim(
            _worker.MaxConcurrentJobs,
            _worker.MaxConcurrentJobs);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeUntilDisconnectedAsync(stoppingToken);
                await Task.Delay(_options.ReconnectDelay, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                _logger.LogWarning(
                    exception,
                    "RabbitMQ Event consumer disconnected for worker {WorkerId}; reconnecting",
                    _worker.WorkerId);
                await Task.Delay(_options.ReconnectDelay, stoppingToken);
            }
        }
    }

    private async Task ConsumeUntilDisconnectedAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(_options.ConnectionString, UriKind.Absolute),
            DispatchConsumersAsync = true,
            ConsumerDispatchConcurrency = _options.ConsumerDispatchConcurrency == 0
                ? checked((ushort)Math.Min(ushort.MaxValue, Math.Max(1, _worker.MaxConcurrentJobs)))
                : _options.ConsumerDispatchConcurrency,
            // The outer service loop owns recovery; avoid two competing
            // connection/channel recovery mechanisms.
            AutomaticRecoveryEnabled = false,
            TopologyRecoveryEnabled = false
        };

        using var connectionLifetime = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
        var deliveryToken = connectionLifetime.Token;
        using var connection = factory.CreateConnection($"KubeJob.Events.{_worker.WorkerId}");
        using var consumeChannel = connection.CreateModel();
        using var publishChannel = connection.CreateModel();

        consumeChannel.BasicQos(0, _options.PrefetchCount, global: false);
        publishChannel.ConfirmSelect();

        var consumeChannelGate = new object();
        var publishChannelGate = new object();
        var disconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        void SignalDisconnected()
        {
            if (disconnected.TrySetResult())
            {
                connectionLifetime.Cancel();
            }
        }

        connection.ConnectionShutdown += (_, _) => SignalDisconnected();
        connection.CallbackException += (_, _) => SignalDisconnected();
        consumeChannel.ModelShutdown += (_, _) => SignalDisconnected();
        publishChannel.ModelShutdown += (_, _) => SignalDisconnected();
        publishChannel.CallbackException += (_, _) => SignalDisconnected();
        consumeChannel.CallbackException += (_, _) => SignalDisconnected();

        foreach (var group in _groups)
        {
            var queue = RabbitMqEventTopology.DeclareSubscription(
                consumeChannel,
                _options,
                group.Subscription,
                group.ByEventKey.Values);

            var expectedGroup = group;
            var consumer = new AsyncEventingBasicConsumer(consumeChannel);
            consumer.ConsumerCancelled += (_, _) =>
            {
                SignalDisconnected();
                return Task.CompletedTask;
            };
            consumer.Received += (_, delivery) => ProcessDeliveryAsync(
                expectedGroup,
                delivery,
                consumeChannel,
                consumeChannelGate,
                publishChannel,
                publishChannelGate,
                SignalDisconnected,
                deliveryToken);

            consumeChannel.BasicConsume(
                queue,
                autoAck: false,
                consumer);
        }

        _logger.LogInformation(
            "RabbitMQ Event consumer active for worker {WorkerId}; subscriptions {Subscriptions}; concurrency {Concurrency}",
            _worker.WorkerId,
            string.Join(",", _groups.Select(group => group.Subscription)),
            _worker.MaxConcurrentJobs);

        await Task.WhenAny(
            disconnected.Task,
            Task.Delay(Timeout.InfiniteTimeSpan, stoppingToken));

        connectionLifetime.Cancel();
        stoppingToken.ThrowIfCancellationRequested();
    }

    private async Task ProcessDeliveryAsync(
        SubscriptionGroup group,
        BasicDeliverEventArgs delivery,
        IModel consumeChannel,
        object consumeChannelGate,
        IModel publishChannel,
        object publishChannelGate,
        Action signalDisconnected,
        CancellationToken stoppingToken)
    {
        try
        {
            await _executionSlots.WaitAsync(stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            BrokerNativeEventMessage message;
            EventSubscriptionDefinition definition;
            try
            {
                message = JsonSerializer.Deserialize<BrokerNativeEventMessage>(
                    delivery.Body.Span,
                    SerializerOptions)
                    ?? throw new JsonException("BrokerNative event message was empty.");
                message.Validate();

                if (!group.ByEventKey.TryGetValue(EventKey(message.Topic, message.RoutingKey), out definition!))
                {
                    throw new JsonException(
                        $"No handler in subscription '{group.Subscription}' accepts event '{message.Topic}/{message.RoutingKey}'.");
                }
            }
            catch (Exception exception) when (
                exception is JsonException or InvalidOperationException or ArgumentException)
            {
                Reject(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
                _logger.LogWarning(
                    exception,
                    "Dead-lettered malformed Event delivery {DeliveryTag} for subscription {Subscription}",
                    delivery.DeliveryTag,
                    group.Subscription);
                return;
            }

            if (await _inbox.IsProcessedAsync(message.EventId, group.Subscription, stoppingToken))
            {
                Ack(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
                return;
            }

            BrokerNativeEventProcessingResult result;
            try
            {
                result = await _processor.ProcessAsync(
                    message,
                    definition,
                    CancellationToken.None,
                    stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }

            switch (result.Disposition)
            {
                case BrokerNativeMessageDisposition.Ack:
                    await _inbox.MarkProcessedAsync(message.EventId, group.Subscription, stoppingToken);
                    Ack(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
                    break;

                case BrokerNativeMessageDisposition.DeadLetter:
                    Reject(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
                    _logger.LogWarning(
                        "Dead-lettered event {EventId} for subscription {Subscription} after attempt {Attempt}: {FailureCode}",
                        message.EventId,
                        group.Subscription,
                        message.Attempt,
                        result.Execution.FailureCode);
                    break;

                case BrokerNativeMessageDisposition.Retry when result.RetryMessage is not null:
                    try
                    {
                        PublishRetryThenAck(
                            group,
                            delivery,
                            result.RetryMessage,
                            consumeChannel,
                            consumeChannelGate,
                            publishChannel,
                            publishChannelGate);
                    }
                    catch
                    {
                        // The publish result may be ambiguous. Retire this
                        // channel generation before any further retry publish.
                        signalDisconnected();
                        throw;
                    }
                    break;

                default:
                    Reject(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
                    _logger.LogError(
                        "Invalid Event disposition for event {EventId}; dead-lettered for subscription {Subscription}",
                        message.EventId,
                        group.Subscription);
                    break;
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            if (!stoppingToken.IsCancellationRequested)
            {
                // Back off even for database/handler-infrastructure failures;
                // immediate requeue can continuously redeliver the same message.
                await Task.Delay(_options.ReconnectDelay, stoppingToken);
                Nack(consumeChannel, consumeChannelGate, delivery.DeliveryTag);
            }
            _logger.LogError(
                exception,
                "Transient RabbitMQ Event transport failure for delivery {DeliveryTag}; requeued",
                delivery.DeliveryTag);
        }
        finally
        {
            _executionSlots.Release();
        }
    }

    private void PublishRetryThenAck(
        SubscriptionGroup group,
        BasicDeliverEventArgs original,
        BrokerNativeEventMessage retryMessage,
        IModel consumeChannel,
        object consumeChannelGate,
        IModel publishChannel,
        object publishChannelGate)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(retryMessage, SerializerOptions);
        lock (publishChannelGate)
        {
            BasicReturnEventArgs? returned = null;
            EventHandler<BasicReturnEventArgs> returnHandler = (_, args) =>
            {
                if (string.Equals(
                        args.BasicProperties.MessageId,
                        retryMessage.EventId,
                        StringComparison.Ordinal))
                {
                    returned = args;
                }
            };

            publishChannel.BasicReturn += returnHandler;
            try
            {
                var properties = publishChannel.CreateBasicProperties();
                properties.Persistent = true;
                properties.ContentType = "application/json";
                properties.Type = "kubejob.broker-native.event.v1";
                properties.MessageId = retryMessage.EventId;
                properties.CorrelationId = retryMessage.CorrelationId;
                properties.Headers = original.BasicProperties.Headers is null
                    ? new Dictionary<string, object>()
                    : new Dictionary<string, object>(original.BasicProperties.Headers);
                properties.Headers["x-kubejob-attempt"] = retryMessage.Attempt;
                properties.Headers["x-kubejob-subscription"] = group.Subscription;

                // Subscription retry is intentionally one fixed-delay queue.
                // Keeping retry delay at queue level avoids per-message TTL
                // head-of-line behavior and prevents one business subscription
                // from spawning a family of physical retry queues.
                publishChannel.BasicPublish(
                    _options.GetEventRetryExchangeName(retryMessage.Topic),
                    group.Subscription,
                    mandatory: true,
                    basicProperties: properties,
                    body: body);

                if (!publishChannel.WaitForConfirms(_options.PublisherConfirmTimeout))
                {
                    throw new IOException(
                        $"RabbitMQ did not confirm event retry '{retryMessage.EventId}' " +
                        $"for subscription '{group.Subscription}'.");
                }

                if (returned is not null)
                {
                    throw new IOException(
                        $"RabbitMQ could not route event retry for subscription '{group.Subscription}'.");
                }

                Ack(consumeChannel, consumeChannelGate, original.DeliveryTag);
            }
            finally
            {
                publishChannel.BasicReturn -= returnHandler;
            }
        }
    }

    private static SubscriptionGroup CreateGroup(
        string subscription,
        IEnumerable<EventSubscriptionDefinition> definitions)
    {
        var byEventKey = new Dictionary<string, EventSubscriptionDefinition>(StringComparer.Ordinal);
        foreach (var definition in definitions)
        {
            var eventKey = EventKey(definition.Topic, definition.RoutingKey);
            if (!byEventKey.TryAdd(eventKey, definition))
            {
                throw new InvalidOperationException(
                    $"Subscription '{subscription}' has multiple handlers for event " +
                    $"'{definition.Topic}/{definition.RoutingKey}'.");
            }
        }

        return new SubscriptionGroup(subscription, byEventKey);
    }

    private static string EventKey(string topic, string routingKey) => $"{topic}\n{routingKey}";

    private static void Ack(IModel channel, object gate, ulong deliveryTag)
    {
        lock (gate)
        {
            if (channel.IsOpen)
            {
                channel.BasicAck(deliveryTag, multiple: false);
            }
        }
    }

    private static void Reject(IModel channel, object gate, ulong deliveryTag)
    {
        lock (gate)
        {
            if (channel.IsOpen)
            {
                channel.BasicReject(deliveryTag, requeue: false);
            }
        }
    }

    private static void Nack(IModel channel, object gate, ulong deliveryTag)
    {
        lock (gate)
        {
            if (channel.IsOpen)
            {
                channel.BasicNack(deliveryTag, multiple: false, requeue: true);
            }
        }
    }

    private sealed record SubscriptionGroup(
        string Subscription,
        IReadOnlyDictionary<string, EventSubscriptionDefinition> ByEventKey);
}
