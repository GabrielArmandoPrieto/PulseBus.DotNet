# PulseBus.DotNet

A modular, transport-agnostic messaging and event-bus library for .NET designed around clean abstractions, deterministic delivery semantics, and pluggable transport providers.

## Prerequisites

* [.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0) or later.
* **RabbitMQ** (local broker instance or Docker container, e.g., `rabbitmq:3-management` on default ports `5672` / `15672`) when running the RabbitMQ transport or playgrounds.
* **HTTP/2 support** (enabled by default in Kestrel on .NET 9) for running the gRPC server and client playgrounds locally.

## Solution Architecture

The solution is organized into 8 projects separating core contracts, transport implementations, shared playground models, and transport-specific runnable samples:

| Project | Role |
| ----- | ----- |
| `PulseBus.DotNet.Abstractions` | Core `IMessagePublisher`, `IRequestClient`, `MessageEnvelope<T>`, `MessageHandlingResult`, `QueryResult<T>`, `DeadLetterContext<T>`, and transport-agnostic contracts. |
| `PulseBus.DotNet.RabbitMQ` | Asynchronous broker-backed transport using RabbitMQ exchanges, queues, consumer workers, DLX routing, and consumer-side dead-letter callbacks. |
| `PulseBus.DotNet.gRPC` | Direct HTTP/2 RPC transport using Protobuf envelopes, unary/stream publishing, synchronous request/response queries, 1-minute default call deadlines, end-to-end cancellation propagation, and producer-side dead-letter callbacks. |
| `PulseBus.DotNet.Playground.Common` | Shared sample payloads, contracts, and helpers reused across the runnable playground applications. |
| `PulseBus.DotNet.Playground.Producer` | Sample producer console/host publishing messages through RabbitMQ. |
| `PulseBus.DotNet.Playground.Consumer` | Sample background consumer processing messages from RabbitMQ and handling retries and dead-letter callbacks. |
| `PulseBus.DotNet.Playground.Producer.gRPC` | Sample gRPC client producer demonstrating unary/stream publishing, synchronous request/response queries, call deadlines, retries, and dead-letter callbacks. |
| `PulseBus.DotNet.Playground.Consumer.gRPC` | Sample ASP.NET Core Kestrel HTTP/2 server hosting `PulseBusGrpcService`. |

## Core Concepts

### Message Envelope (`MessageEnvelope<T>`)

Every message dispatched across any transport is wrapped in a strongly typed `MessageEnvelope<T>` carrying:

* `MessageId`: Unique identifier for idempotency and tracing.
* `CorrelationId`: Distributed tracing identifier across service boundaries.
* `Category`: Logical routing key / topic / event name.
* `Payload`: Strongly typed domain message payload.
* `AttemptCount`: Delivery attempt counter tracked across retries.

### Handling Outcomes (`MessageHandlingResult`)

Handlers return a deterministic `MessageHandlingResult` indicating how the transport should proceed:

* `Succeeded`: Processing completed successfully.
* `Retry`: Transient failure; specifies an optional `RetryAfter` delay before re-dispatching.
* `DeadLetter`: Non-recoverable / poison message; escalates immediately to dead-letter handling without further retries.

## Transports

### 1. RabbitMQ (`PulseBus.DotNet.RabbitMQ`)

Asynchronous, broker-mediated messaging model:

* The producer (`PulseBus.DotNet.Playground.Producer`) publishes to a topic exchange and returns once the broker acknowledges receipt.
* Consumers (`PulseBus.DotNet.Playground.Consumer`) pull messages asynchronously and acknowledge (`Ack`), delay/re-publish (`Retry`), or route failed/exhausted messages to a Dead-Letter Exchange (`DLX`).

#### Configuration (`appsettings.json` — `PulseBus:RabbitMQ`)

`RabbitMqOptions` defines `RabbitMqOptions.SectionName = "PulseBus:RabbitMQ"` so applications and playgrounds can bind connection and exchange topology settings directly from `appsettings.json`:

```json
{
  "PulseBus": {
    "RabbitMQ": {
      "HostName": "localhost",
      "Port": 5672,
      "UserName": "guest",
      "Password": "guest",
      "VirtualHost": "/",
      "ExchangeName": "pulsebus.topic",
      "ExchangeType": "topic",
      "DeadLetterExchangeName": "pulsebus.dlx"
    }
  }
}
```

| Property | Type | Default | Description |
| ----- | ----- | ----- | ----- |
| `HostName` | `string` | `"localhost"` | RabbitMQ broker hostname or IP address. |
| `Port` | `int` | `5672` | RabbitMQ AMQP broker port. |
| `UserName` | `string` | `"guest"` | Username used to authenticate against the RabbitMQ broker. |
| `Password` | `string` | `"guest"` | Password used to authenticate against the RabbitMQ broker. |
| `VirtualHost` | `string` | `"/"` | Target RabbitMQ virtual host. |
| `ExchangeName` | `string` | `"pulsebus.topic"` | Primary exchange name where messages are published. |
| `ExchangeType` | `string` | `"topic"` | Exchange routing type (e.g., `"topic"`, `"direct"`, `"fanout"`). |
| `DeadLetterExchangeName` | `string` | `"pulsebus.dlx"` | Dead-letter exchange (`DLX`) name used for rejected or retry-exhausted messages. |

Binding from `appsettings.json` via `RabbitMqOptions.SectionName`:

```csharp
var configuration = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
    .Build();

builder.Services.AddPulseBusRabbitMq(options =>
{
    configuration
        .GetSection(RabbitMqOptions.SectionName)
        .Bind(options);
});
```

#### Consumer-Side Dead-Letter Callbacks (OCP Extension Point)

In RabbitMQ, dead-letter transitions happen on the consumer side when a handler returns `MessageHandlingResult.DeadLetter(...)` or exhausts its retry policy. `PulseBus.DotNet.RabbitMQ` exposes a typed callback option (`RabbitMqDeadLetterOptions<T>`) so applications can react cleanly (e.g., audit logging, persistence, or alerting) without modifying transport internals:

```csharp
builder.Services.Configure<RabbitMqDeadLetterOptions<OrderCreatedPayload>>(options =>
{
    options.OnDeadLetter = async (context, cancellationToken) =>
    {
        // Persist audit record, update database status, or emit alert.
        Console.WriteLine(
            $"RabbitMQ DeadLetter [{context.Origin}] for {context.Envelope.MessageId}: {context.Reason}");
        await Task.CompletedTask;
    };
});
```

### 2. gRPC (`PulseBus.DotNet.gRPC`)

Synchronous, direct HTTP/2 all-or-nothing RPC transport between producer and consumer:

#### Configuration (`appsettings.json` — `PulseBus:Grpc:*`)

`PulseBus.DotNet.gRPC` exposes strongly typed configuration sections bound automatically via `AddPulseBusGrpcCore(builder.Configuration)` (or overridden programmatically):

```json
{
  "PulseBus": {
    "Grpc": {
      "Client": {
        "ChannelType": "Tcp",
        "Address": "http://localhost:5080",
        "WebhookPath": null,
        "WebhookSignature": null,
        "DefaultTimeout": "00:00:15",
        "MaxReceiveMessageSizeBytes": null,
        "MaxSendMessageSizeBytes": null,
        "AllowInsecureHttp2": true,
        "ChannelRetry": {
          "Enabled": true,
          "MaxAttempts": 3,
          "InitialBackoff": "00:00:00.200",
          "MaxBackoff": "00:00:02",
          "BackoffMultiplier": 2.0
        }
      },
      "Server": {
        "ChannelType": "Tcp",
        "WebhookPath": null,
        "ExpectedWebhookSignature": null,
        "MaxReceiveMessageSizeBytes": null,
        "MaxSendMessageSizeBytes": null,
        "EnableDetailedErrors": false,
        "EnableReflection": false,
        "RouteInvalidEnvelopesToDeadLetter": false
      },
      "RetryPolicy": {
        "MaxRetryAttempts": 3,
        "FallbackRetryDelay": "00:00:02"
      }
    }
  }
}
```

##### `PulseBus:Grpc:Client` (`GrpcClientOptions`)

| Property | Type | Default | Description |
| ----- | ----- | ----- | ----- |
| `ChannelType` | `ChannelType` | `ChannelType.Tcp` | Shared channel type defined in `PulseBus.DotNet.Abstractions` (e.g., `Tcp` or `Webhook`). |
| `Address` | `string` | `""` | Target gRPC server or webhook endpoint URI (e.g., `"https://localhost:7001"` or `"http://localhost:5080"`). |
| `WebhookPath` | `string?` | `null` | Optional relative path when `ChannelType` is `Webhook` (e.g., `"/pulsebus/webhook"`). |
| `WebhookSignature` | `string?` | `null` | Optional shared secret or signature header value for webhook deliveries. |
| `DefaultTimeout` | `TimeSpan` | `00:00:15` (15s) | Default per-call timeout applied as a gRPC deadline when none is explicitly passed. |
| `MaxReceiveMessageSizeBytes` | `int?` | `null` | Maximum size in bytes for incoming gRPC messages (`null` uses the client default). |
| `MaxSendMessageSizeBytes` | `int?` | `null` | Maximum size in bytes for outgoing gRPC messages (`null` uses the client default). |
| `AllowInsecureHttp2` | `bool` | `false` | Enables HTTP/2 unencrypted traffic (`h2c`) for local development without TLS. |
| `ChannelRetry.Enabled` | `bool` | `true` | Enables gRPC channel service-config retries for transient transport failures. |
| `ChannelRetry.MaxAttempts` | `int` | `3` | Maximum channel-level retry attempts. |
| `ChannelRetry.InitialBackoff` | `TimeSpan` | `00:00:00.200` | Initial backoff interval between channel retry attempts. |
| `ChannelRetry.MaxBackoff` | `TimeSpan` | `00:00:02` | Maximum backoff cap between channel retry attempts. |
| `ChannelRetry.BackoffMultiplier` | `double` | `2.0` | Exponential backoff multiplier applied across channel retries. |

##### `PulseBus:Grpc:Server` (`GrpcServerOptions`)

| Property | Type | Default | Description |
| ----- | ----- | ----- | ----- |
| `ChannelType` | `ChannelType` | `ChannelType.Tcp` | Shared channel type defined in `PulseBus.DotNet.Abstractions` (e.g., `Tcp` or `Webhook`). |
| `WebhookPath` | `string?` | `null` | Optional route path when hosting a webhook endpoint. |
| `ExpectedWebhookSignature` | `string?` | `null` | Optional expected signature/secret to validate incoming webhook calls. |
| `MaxReceiveMessageSizeBytes` | `int?` | `null` | Maximum size in bytes for incoming gRPC requests (`null` uses the server default). |
| `MaxSendMessageSizeBytes` | `int?` | `null` | Maximum size in bytes for outgoing gRPC responses (`null` uses the server default). |
| `EnableDetailedErrors` | `bool` | `false` | Includes detailed exception messages in `RpcException` responses (enable only in development). |
| `EnableReflection` | `bool` | `false` | Enables gRPC server reflection when hosted in ASP.NET Core. |
| `RouteInvalidEnvelopesToDeadLetter` | `bool` | `false` | Routes unknown categories or payload deserialization errors to `DeadLetter` instead of failing the RPC call with an error status when `true`. |

##### `PulseBus:Grpc:RetryPolicy` (`GrpcRetryPolicyOptions`) & Publisher Timeout (`GrpcPublisherOptions`)

| Section / Options Class | Property | Type | Default | Description |
| ----- | ----- | ----- | ----- | ----- |
| `PulseBus:Grpc:RetryPolicy` | `MaxRetryAttempts` | `int` | `3` | Maximum application-level retry attempts when a handler returns `MessageHandlingResult.Retry(...)`. |
| `PulseBus:Grpc:RetryPolicy` | `FallbackRetryDelay` | `TimeSpan` | `00:00:02` | Fallback delay used between retries when no `RetryAfter` hint is provided. |
| `GrpcPublisherOptions` | `CallTimeout` | `TimeSpan` | `00:01:00` (1m) | Per-call deadline timeout applied to outbound gRPC publish and query calls (`PublishAsync`, `PublishStreamAsync`, `RequestAsync`). |

#### Client Registration & Default 1-Minute Call Timeout

Register the gRPC client, publisher (`IMessagePublisher`), and request client (`IRequestClient`) via `AddPulseBusGrpcClient`:

```csharp
builder.Services.AddPulseBusGrpcClient(
    configureOptions: client =>
    {
        client.Address = "http://localhost:5080";
        client.AllowInsecureHttp2 = true;
    },
    configurePublisherOptions: publisher =>
    {
        // Defaults to TimeSpan.FromMinutes(1) (1 minute) if not explicitly overridden.
        publisher.CallTimeout = TimeSpan.FromMinutes(1);
    });
```

* **`GrpcPublisherOptions.CallTimeout`**: Defaults to **1 minute** (`00:01:00`). On every RPC invocation (`PublishAsync`, `PublishStreamAsync`, and `RequestAsync`), `GrpcMessagePublisher` and `GrpcRequestClient` compute a fresh UTC `CallOptions.Deadline` from `CallTimeout` (falling back to `GrpcClientOptions.DefaultTimeout` when `CallTimeout <= TimeSpan.Zero`).
* **No Duplicate Retries on Deadline Exceeded**: Because gRPC is synchronous, retrying immediately on a timeout risks spawning concurrent duplicate executions on the consumer if an operation is still winding down. When `StatusCode.DeadlineExceeded` occurs on publish calls, `GrpcMessagePublisher` aborts the attempt without retrying and routes the envelope through the producer's dead-letter pipeline (`OnDeadLetter`). On query calls, `GrpcRequestClient` returns `QueryResult<T>.Failure("DEADLINE_EXCEEDED", ...)` without retrying.

#### Synchronous Request / Response Queries (`IRequestClient` & `QueryResult<T>`)

In addition to event/command publishing (`IMessagePublisher`), `PulseBus.DotNet.gRPC` supports typed request/response queries over HTTP/2 via `IRequestClient` and `QueryResult<T>`, preserving SRP and ISP across transports:

* **Client Invocation (`IRequestClient`)**: Sends a `MessageEnvelope<TRequest>` with `MessageId`, `CorrelationId`, and `Category`, returning a deterministic `QueryResult<TResponse>` (`IsSuccess`, `Data`, `ErrorCode`, `ErrorMessage`) without relying on exceptions for expected domain or timeout failures:

```csharp
var queryEnvelope = new MessageEnvelope<ProductTransactionsRequest>
{
    MessageId = Guid.NewGuid(),
    CorrelationId = correlationId,
    Category = "payments.transactions.by-product",
    Payload = new ProductTransactionsRequest(productId)
};

var queryResult = await requestClient.RequestAsync<
    ProductTransactionsRequest,
    List<ProductTransactionDto>>(queryEnvelope, cancellationToken);

if (!queryResult.IsSuccess)
{
    Console.WriteLine($"Query failed [{queryResult.ErrorCode}]: {queryResult.ErrorMessage}");
}
```

* **Server Dispatch (`scopedQueryDispatchDelegate`)**: `AddPulseBusGrpcServer` accepts an optional `ScopedEnvelopeQueryDispatchDelegate` alongside `ScopedEnvelopeDispatchDelegate`, resolving scoped services per query, honoring `cancellationToken`, and serializing responses via `mapper.ToEnvelopeResponse(request, queryResult)`:

```csharp
builder.Services.AddPulseBusGrpcServer(
    scopedDispatchDelegate: async (scopedServices, request, mapper, cancellationToken) =>
    {
        // Handle event/command publishing
        return MessageHandlingResult.Success();
    },
    scopedQueryDispatchDelegate: async (scopedServices, request, mapper, cancellationToken) =>
    {
        var envelope = mapper.ToMessageEnvelope<ProductTransactionsRequest>(request);
        var transactions = await LoadTransactionsAsync(envelope.Payload.ProductId, cancellationToken);

        return mapper.ToEnvelopeResponse(
            request,
            QueryResult<List<ProductTransactionDto>>.Success(transactions));
    });
```

#### End-to-End Cancellation Propagation (All-or-Nothing Lifecycle)

Unlike asynchronous broker transports, a gRPC call is a single end-to-end execution unit:

1. **Producer Deadline**: When the client's `CallOptions.Deadline` expires (e.g., after 1 minute), gRPC cancels the HTTP/2 stream and raises `StatusCode.DeadlineExceeded`.
2. **Server Propagation**: `PulseBusGrpcService` forwards `ServerCallContext.CancellationToken` directly into `EnvelopeDispatchDelegate` / `EnvelopeQueryDispatchDelegate` and the scoped consumer handler (`AddPulseBusGrpcServer`).
3. **Clean Consumer Abort**: Cooperative handlers observing `cancellationToken` receive `OperationCanceledException` as soon as the deadline expires, aborting in-flight work cleanly so no orphaned records or side effects remain without producer confirmation.
4. **Cancellation Classification**: `PulseBusGrpcService` catches `OperationCanceledException` when `context.CancellationToken.IsCancellationRequested` is true and returns `StatusCode.DeadlineExceeded` or `StatusCode.Cancelled` rather than misclassifying client cancellations as poison dead-letter messages.

#### Producer-Side Dead-Letter Callbacks (OCP Extension Point)

Because gRPC has no intermediary broker queue to hold dead-lettered messages, `PulseBus.DotNet.gRPC` exposes a typed callback option per payload type (`GrpcDeadLetterOptions<T>`) on the producer side:

```csharp
builder.Services.Configure<GrpcDeadLetterOptions<OrderCreatedPayload>>(options =>
{
    options.OnDeadLetter = async (context, cancellationToken) =>
    {
        // Persist audit record, mark outbox row as Failed, or emit alert.
        Console.WriteLine(
            $"gRPC DeadLetter [{context.Origin}] for {context.Envelope.MessageId}: {context.Reason}");
        await Task.CompletedTask;
    };
});
```

## Running the Playgrounds

1. **gRPC Playground**:
   * Start `PulseBus.DotNet.Playground.Consumer.gRPC` (listens over HTTP/2 on `http://localhost:5080`).
   * Run `PulseBus.DotNet.Playground.Producer.gRPC` to exercise standard delivery, synchronous request/response queries, retry policies, dead-letter escalation, and 1-minute call deadline cancellation.
2. **RabbitMQ Playground**:
   * Ensure a local RabbitMQ instance is running.
   * Start `PulseBus.DotNet.Playground.Consumer` and `PulseBus.DotNet.Playground.Producer`.

## Roadmap

* [x] Core abstractions & envelope contracts (`PulseBus.DotNet.Abstractions`)
* [x] RabbitMQ asynchronous transport, DLX routing, and consumer dead-letter callbacks (`PulseBus.DotNet.RabbitMQ`)
* [x] gRPC HTTP/2 transport, synchronous request/response queries, retries, 1-minute default `CallTimeout`, end-to-end cancellation propagation, and producer dead-letter callbacks (`PulseBus.DotNet.gRPC`)
* [x] Runnable Producer/Consumer playgrounds (`PulseBus.DotNet.Playground.*`)
* [ ] Apache Kafka distributed streaming transport & playgrounds (`PulseBus.DotNet.Kafka`)