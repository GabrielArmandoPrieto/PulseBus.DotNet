# PulseBus.DotNet

An asynchronous messaging library in **.NET 9** designed to decouple event/command publishing and consumption from the underlying transport infrastructure, featuring native support for contextual envelopes (`MessageEnvelope<T>`), handler outcome processing, retries, and Dead Letter Queues (DLQ).

## Prerequisites

* **[.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0)**
* **[Docker](https://www.docker.com/)** (required if you want to run the RabbitMQ broker and test the playground projects locally)
* **Visual Studio 2022** (17.11+) or any IDE / CLI compatible with .NET 9

## Solution Architecture

* **`PulseBus.DotNet.Abstractions`**: Core contracts, envelopes (`MessageEnvelope<T>`), processing outcomes (`MessageHandlingResult`), policies/options, and abstractions for handlers, publishers, and consumers.
* **`PulseBus.DotNet.RabbitMQ`**: RabbitMQ transport implementation (`RabbitMqConnectionProvider`, `RabbitMqMessagePublisher`, `RabbitMqMessageConsumer`).
* **`PulseBus.DotNet.Playground.Common`**: Shared utilities for local testing, including `PlaygroundCommon.GetRabittProvider()` to centralize connection setup without coupling `Producer` or `Consumer`.
* **`PulseBus.DotNet.Playground.Consumer`**: Sample consumer featuring `SampleNotificationHandler` listening on configured categories (`notifications.test`).
* **`PulseBus.DotNet.Playground.Producer`**: Sample producer publishing typed envelopes (`SampleNotificationPayload`) with contextual metadata.

## Key Design & Messaging Decisions

* **Routing and Context in `MessageEnvelope<T>`**:
  * `Category` defines message routing (e.g., `notifications.test`).
  * `TenantId`, `CorrelationId`, and `Headers` carry multi-tenant ownership (e.g., `colegio-montemorel`), traceability, and source metadata (`x-source`) without polluting routing logic.
* **Broker Message Immutability and `ACK` / `NACK`**:
  * Once a message is published to RabbitMQ, its body and properties remain immutable in the broker for the consumer.
  * The consumer confirms successful processing via `BasicAckAsync` (*Acknowledgment*).
  * On a retryable failure (`Retry`), the consumer applies the configured delay and invokes `BasicNackAsync` with `requeue: true` (*Negative Acknowledgment* with requeueing); if the service restarts during an in-memory delay, RabbitMQ automatically returns the message to `Ready` upon channel/connection drop so another consumer or the restarted instance can pick it up.
  * For Dead Letter routing or permanent discard, the envelope is published to `_options.DeadLetterExchangeName` and the original message is acknowledged (`BasicAckAsync`).
* **External Retry Tracking & Idempotency**:
  * To track retry counts or prevent duplicate/burst submissions (such as accidental double-clicks in payment flows) without mutating messages in the broker, an external short-TTL store like **Redis** indexed by flow/context identifiers (`CorrelationId` or composite keys with `TenantId`) is recommended, while keeping core business validations in the owning microservice.

## Running Locally with Docker

### 1. Start RabbitMQ Locally

```bash
docker run -d --name rabbitmq-local -p 5672:5672 -p 15672:15672 rabbitmq:3.13-management
```

* AMQP Endpoint: `localhost:5672`
* Management UI: `http://localhost:15672` (`guest` / `guest`)

### 2. Run `Consumer` and `Producer`

#### Option A: Visual Studio (Shared Multiple Startup Projects)

The solution includes a shared launch profile (`PulseBus.DotNet.slnLaunch`) preconfigured to start both playground applications simultaneously:

1. `PulseBus.DotNet.Playground.Consumer` (`Start`)
2. `PulseBus.DotNet.Playground.Producer` (`Start`)

Simply open `PulseBus.DotNet.sln` in Visual Studio and press **F5** (or click **Start**). Both console applications will launch together, with `Consumer` initializing its queue bindings while `Producer` waits briefly before publishing the test `MessageEnvelope<SampleNotificationPayload>`.

> **Note:** Remember to commit the generated `.slnLaunch` file to the repository so anyone cloning the solution gets the shared startup profile automatically.

#### Option B: Separate Terminals (.NET CLI)

1. Start `PulseBus.DotNet.Playground.Consumer` first so it declares exchanges, queues, and bindings and begins listening on `notifications.test`:

   ```bash
   dotnet run --project PulseBus.DotNet.Playground.Consumer
   ```

2. Run `PulseBus.DotNet.Playground.Producer` in a second terminal to publish the test message:

   ```bash
   dotnet run --project PulseBus.DotNet.Playground.Producer
   ```

## Next Steps

* Implement and validate the **gRPC** transport within the same `PulseBus.DotNet` abstraction architecture.
* Integrate external Redis persistence for retry counting and idempotency controls in production scenarios.