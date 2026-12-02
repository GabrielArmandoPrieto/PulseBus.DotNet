# PulseBus.DotNet

A lightweight, modular messaging and event-driven processing library in **.NET 9** designed to decouple event/command publishing and consumption from transport infrastructure, featuring contextual envelopes (`MessageEnvelope<T>`), handler outcome processing, broker-native retries with dynamic TTL + DLX parcels, Dead Letter Queue (DLQ) isolation, OCP-compliant dead-letter callbacks, and optional Redis-backed retry tracking.

## Prerequisites

- **[.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0)**
- **[Docker](https://www.docker.com/)** (required if you want to run RabbitMQ and optional Redis locally for testing)
- **Visual Studio 2022** (17.11+) or any IDE / CLI compatible with .NET 9

## Architecture Overview

`PulseBus.DotNet` separates message contracts, envelope metadata, retry policies, dead-letter extension hooks, and transport-specific implementations so producers and consumers remain decoupled from infrastructure details:

- **`PulseBus.DotNet.Abstractions`**: Defines core contracts, `MessageEnvelope<TPayload>` (kept strictly as a data DTO across transports), `IMessageHandler<TPayload>`, `MessageHandlingResult` (`Success`, `Retry`, `DeadLetter`), `RetryPolicy`, `IRetryAttemptTracker`, and shared dead-letter abstractions (`OnDeadLetterAsync<T>`, `DeadLetterContext<T>`, `DeadLetterOrigin`).
- **`PulseBus.DotNet.RabbitMQ`**: Implements topic-based publishing and durable consumption (`RabbitMqConnectionProvider`, `RabbitMqMessagePublisher`, `RabbitMqMessageConsumer`, `RabbitMqRetryPublisher` / `IRabbitMqRetryPublisher`, and `RabbitMqDeadLetterOptions<TPayload>`) using broker-native **dynamic TTL + DLX retry parcels**, automatic dead-letter routing, and DI-configured dead-letter callbacks.
- **`PulseBus.DotNet.gRPC`**: Implements direct RPC transport integration (`PulseBus.DotNet.gRPC`) between gRPC clients/producers and gRPC server/consumer endpoints while preserving `MessageEnvelope<T>` compatibility and producer-side dead-letter handling.
- **`PulseBus.DotNet.Playground.Common`**: Shared utilities for local testing, including `PlaygroundCommon.GetRabittProvider()` and shared gRPC/common helpers to centralize setup without coupling playgrounds to transport internals.
- **`PulseBus.DotNet.Playground.Consumer`**: Sample RabbitMQ consumer featuring `SampleNotificationHandler` listening on configured categories (`notifications.test`) and wiring consumer-side `RabbitMqDeadLetterOptions<T>`.
- **`PulseBus.DotNet.Playground.Producer`**: Sample RabbitMQ producer publishing typed envelopes (`SampleNotificationPayload`) with contextual metadata and producer-side dead-letter fallback handling.
- **`PulseBus.DotNet.Playground.Consumer.gRPC`**: Sample gRPC server/consumer playground hosting gRPC endpoints and processing incoming envelopes.
- **`PulseBus.DotNet.Playground.Producer.gRPC`**: Sample gRPC client/producer playground sending envelopes and handling producer-side dead-letter callbacks on call/transport failure.

## Key Design & Messaging Decisions

- **Routing and Context in `MessageEnvelope<T>`**:
  - `MessageEnvelope<T>` remains strictly a clean data DTO across transports to preserve compatibility.
  - `Category` defines message routing (e.g., `notifications.test`, `billing.test`).
  - `TenantId`, `CorrelationId`, and `Headers` carry multi-tenant ownership (e.g., `colegio-montemorel`), traceability, and source metadata (`x-source`) without polluting routing logic.
- **Dead-Letter Handling by Transport Architecture (Open/Closed Principle)**:
  - Transport libraries remain closed to modification and open to extension via external `OnDeadLetterAsync<T>` delegates registered through DI options rather than hardcoding business side effects inside the transport.
  - **RabbitMQ (Broker-Mediated Async)**: Once the Producer publishes a message to the broker, its role ends (unless an immediate publish failure occurs). When a retry is needed, the Consumer sends the message back to the broker into a retry parcel queue, and the **broker itself handles the delay/timeout (`x-message-ttl`)** before dead-lettering it back to the main exchange for redelivery. `AttemptCount` increments, retry exhaustion, and dead-letter routing happen on the Consumer side (`RabbitMqMessageConsumer`), where consumer-driven dead-letter callbacks also execute (while `RabbitMqRetryPublisher` handles explicit producer-side dead-letter routing).
  - **gRPC (Direct RPC Call)**: The Producer maintains a direct call context with the gRPC endpoint and observes the response/outcome directly, so producer-side dead-letter delegates execute on the Producer side when a message cannot be delivered or is routed to dead-letter there.
- **Broker Message Immutability and `ACK` / `NACK` (RabbitMQ)**:
  - Once published to RabbitMQ, a message's body and properties remain immutable in the broker for the consumer.
  - Successful processing is confirmed via `BasicAckAsync`.
  - When a message is routed to Dead Letter or permanently discarded, it is published to the Dead Letter exchange / `.dlq` queue and the original delivery is acknowledged (`BasicAckAsync`).

## Key Concepts & Semantics

### 1. `AttemptCount` vs. `MaxAttempts`

- **`MessageEnvelope<TPayload>.AttemptCount`**: Represents the **current attempt number** of a message (starting at `0` when created by a producer). Producers should leave `AttemptCount` at its default value (`0`) when publishing new messages.
- **`RetryPolicy.MaxAttempts`**: Configured on the **consumer** side to define the maximum number of retry attempts allowed before a failing message is routed to the Dead Letter Queue (`.dlq`).

### 2. Dynamic Retry Parcels (TTL + DLX)

Instead of blocking consumer threads with in-memory delays (`Task.Delay`) or creating an unbounded number of queues for every arbitrary delay, the RabbitMQ consumer uses **bucketed dynamic retry parcels**:

- Requested retry delays are rounded up to the nearest configured `parcelStep` (default: `5 seconds`). For example, with a `5s` step, a `7s` retry delay maps to the `10s` parcel (`TtlMs = 10000`).
- For each `(parcelBucket, category)` pair, the consumer sends the message back to a cached durable retry queue (e.g., `pulsebus.topic.retry.5s.notifications.test`), and the broker enforces the wait via:
  - `x-message-ttl` matching the bucket duration.
  - `x-dead-letter-exchange` and `x-dead-letter-routing-key` pointing back to the main category topic so once the broker timeout expires, messages automatically return for reprocessing without active polling.
- Subsequent retries for the same bucket and category reuse the cached topology without re-declaring queues.

### 3. Dead Letter Routing & Callbacks (`DeadLetterOrigin`)

A message is routed to the Dead Letter Exchange / `.dlq` queue (e.g., `pulsebus.topic.notifications.test.dlq`) and acknowledged (`BasicAckAsync`) from the working queue in two consumer scenarios:

1. **Consumer Rejected (`DeadLetterOrigin.ConsumerRejected`)**: The handler returns `MessageHandlingResult.DeadLetter(...)` (or an unsupported channel/dead-letter outcome occurs).
2. **Retry Exhausted (`DeadLetterOrigin.RetryExhausted`)**: The handler returns `MessageHandlingResult.Retry(...)` and the resolved attempt count exceeds `RetryPolicy.MaxAttempts`.

When `RabbitMqDeadLetterOptions<TPayload>` is registered in DI (`IServiceProvider`), `RabbitMqMessageConsumer` invokes `OnDeadLetter` with a `DeadLetterContext<T>` (`Envelope`, `Origin`, `Reason`, `AttemptCount`) while isolating callback exceptions so consumer acknowledgement (`BasicAckAsync`) is never broken. On the producer side, `RabbitMqRetryPublisher` / gRPC producer flows invoke their configured dead-letter delegate on producer-side dead-letter routing.

### 4. Optional Redis Retry Attempt Tracking

`RabbitMqMessageConsumer` supports two operational modes for tracking retry counts:

- **With Redis (`useRedisRetryTracker = true`)**: Uses `RedisRetryAttemptTracker` (via `StackExchange.Redis` in the playground) to persist atomic attempt counters per message across consumer restarts. When a message succeeds or moves to Dead Letter, its tracker state is cleaned up.
- **Without Redis (`useRedisRetryTracker = false`)**: Operates with zero Redis dependency, relying solely on `MessageEnvelope.AttemptCount` carried through the broker across retry parcel cycles.

## Local Infrastructure Setup & Running Locally

Run local RabbitMQ (with Management UI) and optional Redis containers via Docker:

```bash
# RabbitMQ with Management UI (http://localhost:15672 - guest/guest, AMQP on localhost:5672)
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

### Running `Consumer` and `Producer` (RabbitMQ and gRPC)

#### Option A: Visual Studio — Configure Startup Projects...

To run a matching pair of projects together in Visual Studio, right-click the **Solution** (`PulseBus.DotNet`) in Solution Explorer and select **Configure Startup Projects...**:

1. Choose **Multiple startup projects** and set **Action = Start** for the transport pair you want to test:
   - **For RabbitMQ**: set `PulseBus.DotNet.Playground.Consumer` (`Start`) and `PulseBus.DotNet.Playground.Producer` (`Start`), and set the others to `None`.
   - **For gRPC**: set `PulseBus.DotNet.Playground.Consumer.gRPC` (`Start`) and `PulseBus.DotNet.Playground.Producer.gRPC` (`Start`), and set the others to `None`.
2. You can also save/use shared multi-startup profiles via `PulseBus.DotNet.slnLaunch` (remember to commit `PulseBus.DotNet.slnLaunch` so the shared startup configuration stays available to the team).
3. Press **F5** (or click **Start**) to launch both projects together.

#### Option B: Separate Terminals (.NET CLI)

**RabbitMQ flow:**

1. Start `PulseBus.DotNet.Playground.Consumer` first so it declares exchanges, queues, and bindings and begins listening on `notifications.test`:

```bash
dotnet run --project PulseBus.DotNet.Playground.Consumer
```

2. Run `PulseBus.DotNet.Playground.Producer` in a second terminal to publish the test message:

```bash
dotnet run --project PulseBus.DotNet.Playground.Producer
```

**gRPC flow:**

1. Start `PulseBus.DotNet.Playground.Consumer.gRPC` first so the gRPC endpoint is listening:

```bash
dotnet run --project PulseBus.DotNet.Playground.Consumer.gRPC
```

2. Run `PulseBus.DotNet.Playground.Producer.gRPC` in a second terminal to send envelopes over gRPC:

```bash
dotnet run --project PulseBus.DotNet.Playground.Producer.gRPC
```

## Usage Example

### Publishing a Message (RabbitMQ Producer + Dead-Letter Callback)

```csharp
var services = new ServiceCollection();
services.AddOptions<RabbitMqDeadLetterOptions<SampleNotificationPayload>>()
    .Configure(options =>
    {
        options.OnDeadLetter = async (context, ct) =>
        {
            Console.WriteLine(
                $"[Producer DeadLetter] MessageId={context.Envelope.MessageId} | Origin={context.Origin} | Reason={context.Reason}");
            await Task.CompletedTask;
        };
    });

await using var serviceProvider = services.BuildServiceProvider();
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

### Configuring and Running a Consumer (with Consumer-Side Dead-Letter Callback)

```csharp
var useRedisRetryTracker = false; // Set to true to persist attempt counts in Redis
IConnectionMultiplexer? redisConnection = null;
IRetryAttemptTracker? retryAttemptTracker = null;

if (useRedisRetryTracker)
{
    redisConnection = await ConnectionMultiplexer.ConnectAsync("localhost:6379");
    retryAttemptTracker = new RedisRetryAttemptTracker(redisConnection.GetDatabase());
}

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
```

### Subscribing Multiple Category Handlers

```csharp
await consumer.SubscribeAsync("notifications.test", notificationHandler);
await consumer.SubscribeAsync("billing.test", billingHandler);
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

## Roadmap

- [x] Core envelope, handler, result abstractions, and OCP dead-letter delegate contracts
- [x] RabbitMQ publisher, retry publisher, and consumer with durable topic topology and dead-letter callbacks
- [x] Dynamic broker-based retry parcels (`TTL` + `DLX` bucketing) and optional Redis attempt tracking
- [x] gRPC transport (`PulseBus.DotNet.gRPC`) and playground client/server integration
- [ ] Apache Kafka transport (`PulseBus.DotNet.Kafka`) — final planned transport in the suite