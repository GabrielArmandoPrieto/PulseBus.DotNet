# PulseBus.DotNet

A lightweight, modular messaging and event-driven processing library in **.NET 9** designed to decouple event/command publishing and consumption from transport infrastructure. It provides contextual envelopes (`MessageEnvelope<T>`), handler outcome processing, broker-native retries with dynamic TTL + DLX parcels, Dead Letter Queue (DLQ) isolation, extensible Dead-Letter callbacks (`OnDeadLetterAsync<T>`), optional Redis-backed retry tracking, and transport implementations for **RabbitMQ** and **gRPC** (with **Apache Kafka** planned next).

## Prerequisites

- **[.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0)**
- **[Docker](https://www.docker.com/)** (required if you want to run RabbitMQ and optional Redis locally for testing)
- **Visual Studio 2022** (17.11+) or any IDE / CLI compatible with .NET 9

## Architecture Overview

`PulseBus.DotNet` separates message contracts, envelope metadata, retry policies, and transport-specific implementations so producers and consumers remain decoupled from infrastructure details:

- **`PulseBus.DotNet.Abstractions`**: Defines core contracts (`MessageEnvelope<TPayload>`, `IMessageHandler<TPayload>`, `MessageHandlingResult`, `RetryPolicy`, `IRetryAttemptTracker`) and shared dead-letter abstractions (`OnDeadLetterAsync<TPayload>`, `DeadLetterContext<TPayload>`, `DeadLetterOrigin`).
- **`PulseBus.DotNet.RabbitMQ`**: Implements topic-based publishing and durable consumption (`RabbitMqConnectionProvider`, `RabbitMqMessagePublisher`, `RabbitMqRetryPublisher`, `RabbitMqMessageConsumer`) using broker-native **dynamic TTL + DLX retry parcels**, automatic dead-letter routing, and DI-configured dead-letter callbacks (`RabbitMqDeadLetterOptions<TPayload>`).
- **`PulseBus.DotNet.Grpc`**: Implements high-throughput internal RPC messaging over HTTP/2 (`GrpcMessagePublisher`, `GrpcMessageService` / server receiver, `GrpcDeadLetterOptions<TPayload>`), translating `MessageEnvelope<TPayload>` across gRPC contracts while keeping the envelope strictly a pure data DTO.
- **`PulseBus.DotNet.Redis`**: Provides `RedisRetryAttemptTracker` for atomic, cross-restart retry attempt persistence.
- **`PulseBus.DotNet.Playground.Common`**: Shared utilities for local testing, including `PlaygroundCommon.GetRabittProvider()` to centralize connection setup without coupling producers or consumers.
- **`PulseBus.DotNet.Playground.Consumer` & `PulseBus.DotNet.Playground.Producer`**: Sample RabbitMQ consumer (`SampleNotificationHandler`) and producer (`SampleNotificationPayload`) listening on and publishing to `notifications.test`.
- **`PulseBus.DotNet.Playground.GrpcServer` & `PulseBus.DotNet.Playground.GrpcClient`**: Sample gRPC server and client demonstrating direct RPC envelope delivery, handler outcomes, and producer-side dead-letter hook execution.

## Key Design & Messaging Decisions

- **Pure Data DTO `MessageEnvelope<T>`**:
  - `MessageEnvelope<T>` contains only serializable data (`MessageId`, `CorrelationId`, `TenantId`, `Category`, `Headers`, `AttemptCount`, `Status`, `Payload`) with zero delegates or transport-specific fields, ensuring seamless serialization across RabbitMQ, gRPC, and future transports.
  - `Category` defines message routing (e.g., `notifications.test`, `billing.test`).
  - `TenantId`, `CorrelationId`, and `Headers` carry multi-tenant ownership (e.g., `colegio-montemorel`), traceability, and source metadata (`x-source`) without polluting routing logic.
- **Open/Closed Principle (OCP) for Dead-Letter Handling**:
  - Transport libraries remain closed to modification and open to extension via `OnDeadLetterAsync<TPayload>` registered through DI options (`RabbitMqDeadLetterOptions<TPayload>` / `GrpcDeadLetterOptions<TPayload>`).
  - The transport invokes the registered delegate without knowing what business side effects it performs (database persistence, audit logging, alerting) and shields the transport acknowledgement flow from hook exceptions.
- **Transport Lifecycle Boundaries (RabbitMQ vs. gRPC)**:
  - **RabbitMQ (Broker-Mediated Async)**: Once the `Producer` publishes a message to the broker, its role ends (unless an immediate publish failure occurs). All retry loops (`TTL + DLX`), `AttemptCount` increments, retry exhaustion, and dead-letter routing happen on the **Consumer** side (`RabbitMqMessageConsumer`). Consequently, consumer-driven dead-letter callbacks execute inside `RabbitMqMessageConsumer` (while `RabbitMqRetryPublisher` handles explicit producer-side dead-letter routing).
  - **gRPC (Direct Request/Response RPC)**: The `Producer` (`GrpcMessagePublisher`) sends the envelope directly to the gRPC endpoint and awaits the handling response. Because the producer remains in the call loop, retry exhaustion and rejection handling—along with the `OnDeadLetterAsync<TPayload>` callback—execute on the **Producer** side.
- **Broker Message Immutability and `ACK` / `NACK` (RabbitMQ)**:
  - Once published to RabbitMQ, a message's body and properties remain immutable in the broker for the consumer.
  - Successful processing is confirmed via `BasicAckAsync`.
  - When a message is routed to Dead Letter or permanently discarded, it is published to the Dead Letter exchange / `.dlq` queue and the original delivery is acknowledged (`BasicAckAsync`).

## Key Concepts & Semantics

### 1. `AttemptCount` vs. `MaxAttempts`

- **`MessageEnvelope<TPayload>.AttemptCount`**: Represents the **current attempt number** of a message (starting at `0` when created by a producer). Producers should leave `AttemptCount` at its default value (`0`) when publishing new messages.
- **`RetryPolicy.MaxAttempts`**: Defines the maximum number of retry attempts allowed before a failing message transitions to Dead Letter (`DeadLetterOrigin.RetryExhausted`).

### 2. Dynamic Retry Parcels (TTL + DLX in RabbitMQ)

Instead of blocking consumer threads with in-memory delays (`Task.Delay`) or creating an unbounded number of queues for every arbitrary delay, the RabbitMQ consumer uses **bucketed dynamic retry parcels**:

- Requested retry delays are rounded up to the nearest configured `parcelStep` (default: `5 seconds`). For example, with a `5s` step, a `7s` retry delay maps to the `10s` parcel (`TtlMs = 10000`).
- For each `(parcelBucket, category)` pair, the consumer declares and caches a durable retry queue (e.g., `pulsebus.topic.retry.5s.notifications.test`) configured with:
  - `x-message-ttl` matching the bucket duration.
  - `x-dead-letter-exchange` and `x-dead-letter-routing-key` pointing back to the main category topic so expired messages automatically return for reprocessing without active polling.
- Subsequent retries for the same bucket and category reuse the cached topology without re-declaring queues.

### 3. Dead-Letter Routing & Extensible `OnDeadLetterAsync<T>` Delegate

A message transitions to Dead Letter with a `DeadLetterContext<TPayload>` (`Envelope`, `Origin`, `Reason`, `AttemptCount`) in two scenarios:

1. **Explicit Rejection (`DeadLetterOrigin.ConsumerRejected`)**: The handler returns `MessageHandlingResult.DeadLetter(...)` for non-recoverable errors.
2. **Retry Exhaustion (`DeadLetterOrigin.RetryExhausted`)**: The handler returns `MessageHandlingResult.Retry(...)` and the resolved attempt count exceeds `RetryPolicy.MaxAttempts`.

When registered via DI options (`RabbitMqDeadLetterOptions<TPayload>` or `GrpcDeadLetterOptions<TPayload>`), the transport automatically executes `OnDeadLetterAsync<TPayload>`:
- **In RabbitMQ**: Executed inside `RabbitMqMessageConsumer.SendToDeadLetterAsync` after publishing to `DeadLetterExchangeName` (`.dlq`), and inside `RabbitMqRetryPublisher.PublishDeadLetterAsync` when invoked from the producer boundary.
- **In gRPC**: Executed inside `GrpcMessagePublisher` on the producer side when the remote handler rejects the message or exhausts configured retries.

### 4. Optional Redis Retry Attempt Tracking

`RabbitMqMessageConsumer` supports two operational modes for tracking retry counts:

- **With Redis (`useRedisRetryTracker = true`)**: Uses `RedisRetryAttemptTracker` backed by `StackExchange.Redis` to persist atomic attempt counters per message across consumer restarts. When a message succeeds or moves to Dead Letter, its tracker state is cleaned up.
- **Without Redis (`useRedisRetryTracker = false`)**: Operates with zero Redis dependency, relying solely on `MessageEnvelope.AttemptCount` carried through the broker across retry parcel cycles.

## Local Infrastructure Setup & Running Locally

For **RabbitMQ** testing, run local RabbitMQ (with Management UI) and optional Redis containers via Docker (**gRPC** runs directly over HTTP/2 without requiring Docker containers):

```bash
# RabbitMQ with Management UI (http://localhost:15672 - guest/guest, AMQP on localhost:5672)
docker run -d --name rabbitmq-local -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management

# Optional Redis for persistent retry attempt tracking
docker run -d --name redis-local -p 6379:6379 redis:7-alpine
```

### Resetting Local State Between Clean RabbitMQ Test Runs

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

### Running the Playgrounds (RabbitMQ & gRPC)

#### Option A: Visual Studio (`Configure Startup Projects...`)

Because the solution includes playgrounds for both **RabbitMQ** and **gRPC**, you must select the matching pair of startup projects depending on which transport you want to test:

1. In Visual Studio, right-click the **`PulseBus.DotNet`** solution in Solution Explorer and select **`Configure Startup Projects...`** (or select it from the startup dropdown).
2. Choose **`Multiple startup projects`** and set the **`Action`** to **`Start`** for the desired transport pair (leaving all other projects set to **`None`**):
   - **To test RabbitMQ:**
     - `PulseBus.DotNet.Playground.Consumer` -> **`Start`**
     - `PulseBus.DotNet.Playground.Producer` -> **`Start`**
   - **To test gRPC:**
     - `PulseBus.DotNet.Playground.GrpcServer` -> **`Start`**
     - `PulseBus.DotNet.Playground.GrpcClient` -> **`Start`**
3. Click **`OK`** and press **`F5`** (or click **`Start`**).

> **Tip:** `PulseBus.DotNet.slnLaunch` stores the default shared startup profile in the repository. If you switch startup projects locally to test gRPC vs. RabbitMQ, avoid committing unintended launch profile overrides unless intended for the team.

#### Option B: Separate Terminals (.NET CLI)

**RabbitMQ:**
1. Start `PulseBus.DotNet.Playground.Consumer` first so it declares exchanges, queues, and bindings and begins listening on `notifications.test`:

```bash
dotnet run --project PulseBus.DotNet.Playground.Consumer
```

2. Run `PulseBus.DotNet.Playground.Producer` in a second terminal to publish the test message:

```bash
dotnet run --project PulseBus.DotNet.Playground.Producer
```

**gRPC:**
1. Start `PulseBus.DotNet.Playground.GrpcServer` first so the HTTP/2 endpoint is ready to receive RPC requests:

```bash
dotnet run --project PulseBus.DotNet.Playground.GrpcServer
```

2. Run `PulseBus.DotNet.Playground.GrpcClient` in a second terminal to send the envelope and observe retries and dead-letter callbacks:

```bash
dotnet run --project PulseBus.DotNet.Playground.GrpcClient
```

## Usage Examples

### 1. RabbitMQ: Registering the Dead-Letter Callback on the Consumer

```csharp
var services = new ServiceCollection();
services.AddOptions<RabbitMqDeadLetterOptions<SampleNotificationPayload>>()
    .Configure(options =>
    {
        options.OnDeadLetter = async (context, ct) =>
        {
            Console.WriteLine(
                $"[Consumer DeadLetter] MessageId={context.Envelope.MessageId} | Origin={context.Origin} | Attempt={context.AttemptCount} | Reason={context.Reason}");
            await Task.CompletedTask;
        };
    });

await using var serviceProvider = services.BuildServiceProvider();
var retryPolicy = Options.Create(new RetryPolicy { MaxAttempts = 5 });

await using var connectionProvider = PlaygroundCommon.GetRabittProvider();
await using var consumer = new RabbitMqMessageConsumer(
    connectionProvider: connectionProvider,
    retryPolicy: retryPolicy,
    retryAttemptTracker: retryAttemptTracker,
    serviceProvider: serviceProvider);

await consumer.SubscribeAsync("notifications.test", new SampleNotificationHandler());
await consumer.StartAsync(cancellationToken);
```

### 2. RabbitMQ: Publishing a Message (Producer)

```csharp
await using var connectionProvider = PlaygroundCommon.GetRabittProvider();
var publisher = new RabbitMqMessagePublisher(connectionProvider);

var envelope = new MessageEnvelope<SampleNotificationPayload>
{
    CorrelationId = Guid.NewGuid().ToString("N"),
    TenantId = "colegio-montemorel",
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

### 3. gRPC: Registering the Dead-Letter Callback on the Producer

```csharp
var services = new ServiceCollection();
services.AddOptions<GrpcDeadLetterOptions<SampleNotificationPayload>>()
    .Configure(options =>
    {
        options.OnDeadLetter = async (context, ct) =>
        {
            Console.WriteLine(
                $"[gRPC Producer DeadLetter] MessageId={context.Envelope.MessageId} | Origin={context.Origin} | Attempt={context.AttemptCount} | Reason={context.Reason}");
            await Task.CompletedTask;
        };
    });

await using var serviceProvider = services.BuildServiceProvider();
```

### 4. Implementing a Message Handler (Transport-Agnostic)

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

## Roadmap

- [x] Core envelope, handler, and result abstractions (`MessageEnvelope<T>` as a pure data DTO)
- [x] RabbitMQ publisher and consumer with durable topic topology
- [x] Dynamic broker-based retry parcels (`TTL` + `DLX` bucketing)
- [x] Dead-letter routing on explicit failure or `MaxAttempts` exhaustion
- [x] Extensible `OnDeadLetterAsync<T>` delegate via DI options (OCP)
- [x] Optional Redis-backed `IRetryAttemptTracker` with broker-only fallback
- [x] gRPC transport for high-throughput internal RPC with producer-side retries and dead-letter callbacks
- [ ] Apache Kafka transport (`PulseBus.DotNet.Kafka`) for distributed event streaming (final transport in the core suite)
- [ ] Idempotency controls and production Redis persistence patterns