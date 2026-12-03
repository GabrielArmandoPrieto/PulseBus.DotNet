using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.DependencyInjection;
using PulseBus.DotNet.Grpc.Options;
using PulseBus.DotNet.Playground.Common.gRPC;

await Task.Delay(3500);

var builder = Host.CreateApplicationBuilder(args);

builder.Configuration.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);

// Register core gRPC options, mapper, and interceptors.
builder.Services.AddPulseBusGrpcCore(builder.Configuration);

// Configure client options directly when running without an appsettings.json file.
builder.Services.Configure<GrpcClientOptions>(options =>
{
    options.Address = "http://localhost:5080";
    options.AllowInsecureHttp2 = true;
});

// Configure publisher call timeout options (defaults to 1 minute per gRPC call attempt).
builder.Services.Configure<GrpcPublisherOptions>(options =>
{
    options.CallTimeout = TimeSpan.FromMinutes(1);
});

// Register the typed gRPC client, IMessagePublisher, and IRequestClient implementations.
builder.Services.AddPulseBusGrpcClient();

builder.Services.Configure<GrpcDeadLetterOptions<OrderCreatedPayload>>(options =>
{
    options.OnDeadLetter = async (context, ct) =>
    {
        Console.WriteLine(
            $"[DeadLetter] MessageId={context.Envelope.MessageId}, Origin={context.Origin}, Attempt={context.AttemptCount}, Reason={context.Reason ?? "none"}");

        // Persist failed message state or write audit record on the producer side.
        await Task.CompletedTask;
    };
});

using var host = builder.Build();

await host.StartAsync();

using var scope = host.Services.CreateScope();
var publisher = scope.ServiceProvider.GetRequiredService<IMessagePublisher>();
var requestClient = scope.ServiceProvider.GetRequiredService<IRequestClient>();

var correlationId = Guid.NewGuid().ToString("N");
var productId = Guid.NewGuid();

// 1. Publish a valid envelope expected to succeed.
var successEnvelope = new MessageEnvelope<OrderCreatedPayload>
{
    MessageId = Guid.NewGuid(),
    CorrelationId = correlationId,
    Category = "orders.created",
    Payload = new OrderCreatedPayload(Guid.NewGuid(), 149.90m)
};

await publisher.PublishAsync(successEnvelope);
Console.WriteLine($"Published 'orders.created' ({successEnvelope.MessageId}).");

// 2. Publish an envelope configured to trigger a dead-letter outcome.
var deadLetterEnvelope = new MessageEnvelope<OrderCreatedPayload>
{
    MessageId = Guid.NewGuid(),
    CorrelationId = correlationId,
    Category = "orders.deadletter-test",
    Payload = new OrderCreatedPayload(Guid.NewGuid(), 0.00m)
};

await publisher.PublishAsync(deadLetterEnvelope);
Console.WriteLine($"Published 'orders.deadletter-test' ({deadLetterEnvelope.MessageId}).");

// 3. Synchronous request/response query over gRPC (e.g., transactions for a sold product).
var transactionsQuery = new MessageEnvelope<ProductTransactionsRequest>
{
    MessageId = Guid.NewGuid(),
    CorrelationId = correlationId,
    Category = "payments.transactions.by-product",
    Payload = new ProductTransactionsRequest(productId)
};

var queryResult = await requestClient.RequestAsync<
    ProductTransactionsRequest,
    List<ProductTransactionDto>>(transactionsQuery);

if (!queryResult.IsSuccess)
{
    Console.WriteLine(
        $"[Query Failed] Category='payments.transactions.by-product', Code={queryResult.ErrorCode}, Message={queryResult.ErrorMessage}");
}
else
{
    var transactions = queryResult.Data ?? [];
    Console.WriteLine(
        $"[Query Success] Received {transactions.Count} transactions for ProductId={productId}.");
}

// 4. Publish an envelope configured to trigger a transient retry outcome.
var retryEnvelope = new MessageEnvelope<OrderCreatedPayload>
{
    MessageId = Guid.NewGuid(),
    CorrelationId = correlationId,
    Category = "orders.retry-test",
    Payload = new OrderCreatedPayload(Guid.NewGuid(), 75.00m)
};

await publisher.PublishAsync(retryEnvelope);
Console.WriteLine($"Published 'orders.retry-test' ({retryEnvelope.MessageId}).");

await host.StopAsync();