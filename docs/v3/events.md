# Event subscriptions

RabbitMQ BrokerNative events are published to the shared `order.exchange` and
delivered to the fixed `log.queue`, `data.queue`, and `notify.queue` capability
queues.

```text
topic + routing key → order.exchange → capability queue → handler → ACK
```

## Register a subscription

The topic and routing key identify the event. The subscription selects one of
the fixed capability queues: `log`, `data`, or `notify`.

```csharp
var orderCreated = EventKey<OrderCreated>.Create(
    "orders",
    "order.created");

builder.Services.AddKubeJobEventHandler<OrderCreated, AuditOrderCreated>(
    orderCreated,
    subscription: "log");
```

Every replica using `log` competes for `log.queue`. Use `data` or `notify`
when a separate capability needs its own copy; arbitrary subscription queues
are intentionally not created.

Map the topic to a transport and start the event consumer:

```csharp
builder.Services.AddKubeJobServer();
builder.Services.ConfigureKubeJobEventRuntimes(options =>
    options.Topics["orders"] = RabbitMqBrokerNativePublisher.Id);
builder.Services.AddRabbitMqKubeJobEventConsumer(options =>
    options.ConnectionString = rabbitMqConnectionString);
```

Event consumers require PostgreSQL for the durable Inbox. Configure it through
the server registration (and initialize the schema during application startup):

```csharp
builder.Services.AddKubeJobServer(options =>
    options.UsePostgreSql(postgresConnectionString));
```

## Kafka event topology

Kafka uses one shared `order.events` topic and three fixed capability consumer
groups. This is the Kafka equivalent of the RabbitMQ exchange and capability
queues; it does not create a topic or consumer group for every event type.

```text
order.events
  ├─ kubejob.<environment>.log     → log handlers
  ├─ kubejob.<environment>.data    → data handlers
  └─ kubejob.<environment>.notify  → notify handlers
```

Register handlers with `log`, `data`, or `notify`, map the logical event topic
to `KafkaBrokerNativePublisher.Id`, and start the Kafka event consumer:

```csharp
builder.Services.ConfigureKubeJobEventRuntimes(options =>
    options.Topics["orders"] = KafkaBrokerNativePublisher.Id);
builder.Services.AddKafkaKubeJobEventConsumer(options =>
    options.BootstrapServers = "kafka-1:9092,kafka-2:9092");
```

Replicas in one capability group share partitions horizontally; the three
groups each receive the event independently. A retry is written only to that
capability's topic, for example `order.events.data.retry`, and a terminal
failure only to `order.events.data.dlq`. It is never republished to
`order.events`, so a data retry cannot invoke log or notify again.

## Retry and dead letters

An acknowledgement is sent only after the handler returns successfully. If a
handler fails, the broker retries that capability queue. A terminal failure
goes to that queue's dead-letter route; it is not republished to every other
capability queue.

For RabbitMQ, each subscription owns one fixed-delay retry queue. The retry copy
returns directly to that subscription queue, so a failure in `data.queue` does
not redeliver the same event to `log.queue` or `notify.queue`. All replicas of
the same subscription continue to compete on the same queue.

`MaxAttempts` controls the retry budget. `RabbitMqBrokerNativeOptions.RetryDelay`
controls the RabbitMQ retry delay. KubeJob deliberately does not create a family
of delay queues per subscription and does not mix per-message expiration with a
queue-level TTL. A generic `RetryPolicy` can still be carried in the envelope for
other transport adapters, but RabbitMQ uses its configured fixed retry delay.

KubeJob does not write an event history to the managed job tables. If the
application needs an audit trail, store the event id and business identifiers in
an application table or an observability pipeline.

Kafka uses its bounded retry tiers instead of TTL queues; see the Kafka section
in [Transport adapters](transport.md#kafka) for the exact delays.

## Delivery semantics

Event delivery is at-least-once. Before a handler runs, the PostgreSQL Inbox
reserves the `(EventId, capability)` key in a transaction; after a successful
handler it commits the transaction, then acknowledges the broker delivery. If a process loses its
broker connection after the Inbox write but before acknowledgement, the
redelivery is acknowledged without calling the handler again.

There remains an unavoidable boundary if a process dies after an external side
effect but before the Inbox write. When that effect must be once-only, put the
effect and Inbox write in the same application database transaction, or make
the external operation idempotent using `EventId` plus a business identifier.


### Transactional processing (PostgreSQL)

The built-in Inbox reserves the unique `(EventId, capability)` key in a transaction
before invoking a handler, and commits it only on success. Concurrent delivery of
the same key is serialized. For atomic PostgreSQL business writes, the handler
must explicitly use `PostgreSqlEventInboxStore.CurrentTransaction` and its connection
for all related SQL. Do not commit/dispose the transaction yourself, use another
connection, or retain it after returning. Failed/canceled/timed-out execution rolls
back the transaction. The optional BrokerNative job Inbox uses the same approach
for `(queue, MessageId)` when PostgreSQL is registered. The execution context also
exposes the application's `IdempotencyKey`.

This is not a distributed transaction: HTTP calls, writes to other databases, and
other externally visible effects remain application-idempotency responsibilities.
Transactions last the duration of opted-in handler execution; keep them short and
size the database pool accordingly. Custom Inbox implementations must override
`ExecuteOnceAsync` to provide comparable atomicity; the compatibility default is
only a non-atomic check/mark sequence.

PostgreSQL also enforces a configurable `InboxIdleTransactionTimeout` (default
10 minutes) to release a transaction left idle by an uncooperative handler.
This is not an execution-time limit and does not terminate arbitrary user code.
