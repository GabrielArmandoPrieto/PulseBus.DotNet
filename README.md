# PulseBus.DotNet

A lightweight, modular messaging and event-driven processing library for .NET built around broker-native retries, dead-letter isolation, and pluggable transport abstractions.

---

## Architecture Overview

`PulseBus.DotNet` separates message contracts, envelope metadata, retry policies, and transport-specific implementations so producers and consumers remain decoupled from infrastructure details:

* **Abstractions (`PulseBus.DotNet.Abstractions`):** Defines `MessageEnvelope<TPayload>`, `IMessageHandler<TPayload>`, `MessageHandlingResult` (`Success`, `Retry`, `DeadLetter`), `RetryPolicy`, and `IRetryAttemptTracker`.
* **RabbitMQ Transport (`PulseBus.DotNet.RabbitMQ`):** Implements topic-based publishing and durable consumption using broker-native **dynamic TTL + DLX retry parcels** and automatic dead-letter routing.
* **Playground (`PulseBus.DotNet.Playground.*`):** Executable producer and consumer samples for end-to-end local verification against RabbitMQ and optional Redis.

---

## Key Concepts & Semantics

### 1. `AttemptCount` vs. `MaxAttempts`

* **`MessageEnvelope<TPayload>.AttemptCount`:** Represents the **current attempt number** of a message (starting at `0` when created by a producer). Producers should leave `AttemptCount` at its default value (`0`) when publishing new messages.
* **`RetryPolicy.MaxAttempts`:** Configured on the **consumer** side to define the maximum number of retry attempts allowed before a failing message is routed to the Dead Letter Queue (`.dlq`).

### 2. Dynamic Retry Parcels (TTL + DLX)

Instead of blocking consumer threads with in-memory delays (`Task.Delay`) or creating an unbounded number of queues for every arbitrary delay, the RabbitMQ consumer uses **bucketed dynamic retry parcels**:

* Requested retry delays are rounded up to the nearest configured `parcelStep` (default: `5 seconds`). For example, with a `5s` step, a `7s` retry delay maps to the `10s` parcel (`TtlMs = 10000`).
* For each `(parcelBucket, category)` pair, the consumer declares and caches a durable retry queue (e.g., `pulsebus.topic.retry.5s.notifications.test`) configured with:
  * `x-message-ttl` matching the bucket duration.
  * `x-dead-letter-exchange` and `x-dead-letter-routing-key` pointing back to the main category topic so expired messages automatically return for reprocessing without active polling.
* Subsequent retries for the same bucket and category reuse the cached topology without re-declaring queues.

### 3. Dead Letter Routing

A message is routed to the Dead Letter Exchange / `.dlq` queue (e.g., `pulsebus.topic.notifications.test.dlq`) and acknowledged (`BasicAckAsync`) from the working queue in two scenarios:

1. **Explicit Dead Letter:** The handler returns `MessageHandlingResult.DeadLetter(...)` for non-recoverable errors.
2. **Retry Exhaustion:** The handler returns `MessageHandlingResult.Retry(...)` and the resolved attempt count exceeds `RetryPolicy.MaxAttempts`.

### 4. Optional Redis Retry Attempt Tracking

`RabbitMqMessageConsumer` supports two operational modes for tracking retry counts:

* **With Redis (`useRedisRetryTracker = true`):** Uses `RedisRetryAttemptTracker` backed by `StackExchange.Redis` to persist atomic attempt counters per `MessageId` across consumer restarts. When a message succeeds or moves to Dead Letter, its tracker state is cleaned up.
* **Without Redis (`useRedisRetryTracker = false`):** Operates with zero Redis dependency, relying solely on `MessageEnvelope.AttemptCount` carried through the broker across retry parcel cycles.

---

## Local Infrastructure Setup

Run local RabbitMQ (with Management UI) and optional Redis containers via Docker:

```bash
# RabbitMQ with Management UI (http://localhost:15672 - guest/guest)
docker run -d --name rabbitmq-local -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management

# Optional Redis for persistent retry attempt tracking
docker run -d --name redis-local -p 6379:6379 redis:7-alpine
```

### Resetting Local State Between Clean Test Runs

Because RabbitMQ category queues, retry parcels, and `.dlq` queues are declared as `durable: true`, purging queues and clearing Redis ensures a clean baseline:

```bash
# Clear Redis keys (if running with Redis enabled)
docker exec redis-local redis-cli FLUSHALL

# Inspect and purge RabbitMQ queues
docker exec rabbitmq-local rabbitmqctl list_queues -p / name messages
docker exec rabbitmq-local rabbitmqctl purge_queue -p / pulsebus.topic.notifications.test
docker exec rabbitmq-local rabbitmqctl purge_queue -p / pulsebus.topic.retry.5s.notifications.test
docker exec rabbitmq-local rabbitmqctl purge_queue -p / pulsebus.topic.notifications.test.dlq
```

---

## Usage Example

### Publishing a Message (Producer)

```csharp
await using var connectionProvider = PlaygroundCommon.GetRabittProvider();
var publisher = new RabbitMqMessagePublisher(connectionProvider);

var envelope = new MessageEnvelope<SampleNotificationPayload>
{
    CorrelationId = Guid.NewGuid().ToString("N"),
    TenantId = "colegio-montemorerel",
    Category = "notifications.test",
    Headers = new Dictionary<string, string>
    {
        ["x-source"] = "playground-producer"
    },
    Payload = new SampleNotificationPayload(
        StudentCode: "STU-2026-001",
        Channel: "telegram",
        Message: "Test message from PulseBus.DotNet.Playground.Producer")
};

await publisher.PublishAsync(envelope, cancellationToken);
```

### Configuring and Running a Consumer

```csharp
var useRedisRetryTracker = false; // Set to true to persist attempt counts in Redis
IConnectionMultiplexer? redisConnection = null;
IRetryAttemptTracker? retryAttemptTracker = null;

if (useRedisRetryTracker)
{
    redisConnection = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
    retryAttemptTracker = new RedisRetryAttemptTracker(redisConnection.GetDatabase());
}

var retryPolicy = Options.Create(new RetryPolicy { MaxAttempts = 5 });
```

### Implementing a Message Handler

```csharp
public sealed class SampleNotificationHandler : IMessageHandler<SampleNotificationPayload>
{
    public Task<MessageHandlingResult> HandleAsync(
        MessageEnvelope<SampleNotificationPayload> envelope,
        CancellationToken cancellationToken = default)
    {
        // Return Success, Retry (with optional delay), or DeadLetter
        return Task.FromResult(
            MessageHandlingResult.Retry("Transient downstream failure", TimeSpan.FromSeconds(5)));
    }
}
```

---

## Roadmap

* [x] Core envelope, handler, and result abstractions
* [x] RabbitMQ publisher and consumer with durable topic topology
* [x] Dynamic broker-based retry parcels (`TTL` + `DLX` bucketing)
* [x] Dead-letter routing on explicit failure or `MaxAttempts` exhaustion
* [x] Optional Redis-backed `IRetryAttemptTracker` with broker-only fallback
* [ ] gRPC transport and high-throughput internal RPC integration