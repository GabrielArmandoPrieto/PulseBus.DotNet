using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using PulseBus.DotNet.Grpc.DependencyInjection;
using PulseBus.DotNet.Grpc.Mapping;
using PulseBus.DotNet.Grpc.Server;
using PulseBus.DotNet.Playground.Common.gRPC;

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.ConfigureKestrel(options =>
{
    // Listen over HTTP/2 on localhost:5080 for local gRPC playground testing.
    options.ListenLocalhost(5080, listenOptions =>
    {
        listenOptions.Protocols = HttpProtocols.Http2;
    });
});

builder.Services.AddPulseBusGrpcCore(builder.Configuration);

builder.Services.AddPulseBusGrpcServer(
    scopedDispatchDelegate: async (scopedServices, request, mapper, cancellationToken) =>
    {
        // Route incoming envelopes by category and resolve handlers from the scoped container.
        switch (request.Category)
        {
            case "orders.created":
                {
                    var envelope = mapper.ToMessageEnvelope<OrderCreatedPayload>(request);
                    // Resolve and execute the domain handler here using scopedServices.
                    // var handler = scopedServices.GetRequiredService<IOrderCreatedHandler>();
                    // return await handler.HandleAsync(envelope, cancellationToken);
                    return MessageHandlingResult.Success();
                }

            case "orders.retry-test":
                {
                    var envelope = mapper.ToMessageEnvelope<OrderCreatedPayload>(request);
                    var logger = scopedServices.GetRequiredService<ILoggerFactory>()
                        .CreateLogger("OrdersRetryTest");

                    using var registration = cancellationToken.Register(() =>
                    {
                        logger.LogWarning(
                            "CancellationToken triggered in Consumer for MessageId={MessageId} at {UtcNow:O}.",
                            envelope.MessageId,
                            DateTime.UtcNow);
                    });

                    try
                    {
                        logger.LogInformation(
                            "Starting long operation (70s) for MessageId={MessageId} at {UtcNow:O}...",
                            envelope.MessageId,
                            DateTime.UtcNow);

                        await Task.Delay(70_000, cancellationToken);

                        // This line should NOT run when the 1-minute client deadline cancels the call.
                        logger.LogInformation(
                            "Completed 70s delay without cancellation for MessageId={MessageId}.",
                            envelope.MessageId);

                        return MessageHandlingResult.Retry("Simulated transient failure", TimeSpan.FromSeconds(2));
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        logger.LogWarning(
                            "OperationCanceledException caught in Consumer handler for MessageId={MessageId}. Aborting work cleanly.",
                            envelope.MessageId);
                        throw;
                    }
                }

            case "orders.deadletter-test":
                {
                    _ = mapper.ToMessageEnvelope<OrderCreatedPayload>(request);
                    return MessageHandlingResult.DeadLetter("Simulated poison message");
                }

            default:
                return MessageHandlingResult.DeadLetter($"Unknown category '{request.Category}'.");
        }
    },
    scopedQueryDispatchDelegate: async (scopedServices, request, mapper, cancellationToken) =>
    {
        var logger = scopedServices.GetRequiredService<ILoggerFactory>()
            .CreateLogger("GrpcQueryHandler");

        switch (request.Category)
        {
            case "payments.transactions.by-product":
                {
                    var envelope = mapper.ToMessageEnvelope<ProductTransactionsRequest>(request);
                    var productId = envelope.Payload?.ProductId ?? Guid.Empty;

                    logger.LogInformation(
                        "Handling query '{Category}' for MessageId={MessageId}, CorrelationId={CorrelationId}, ProductId={ProductId}.",
                        request.Category,
                        envelope.MessageId,
                        envelope.CorrelationId,
                        productId);

                    if (productId == Guid.Empty)
                    {
                        var invalidResult = QueryResult<List<ProductTransactionDto>>.Failure(
                            "INVALID_PRODUCT_ID",
                            "ProductId must be a non-empty GUID.");

                        return mapper.ToEnvelopeResponse(request, invalidResult);
                    }

                    // Simulate async lookup (e.g., EF Core query) honoring cancellationToken.
                    await Task.Delay(150, cancellationToken);

                    var now = DateTime.UtcNow;
                    var transactions = new List<ProductTransactionDto>
                    {
                        new(Guid.NewGuid(), productId, 149.90m, "Completed", now.AddMinutes(-12)),
                        new(Guid.NewGuid(), productId, 149.90m, "Completed", now.AddMinutes(-3))
                    };

                    var queryResult = QueryResult<List<ProductTransactionDto>>.Success(transactions);

                    return mapper.ToEnvelopeResponse(request, queryResult);
                }

            default:
                {
                    var unknownResult = QueryResult<List<ProductTransactionDto>>.Failure(
                        "UNKNOWN_QUERY_CATEGORY",
                        $"Unsupported query category '{request.Category}'.");

                    return mapper.ToEnvelopeResponse(request, unknownResult);
                }
        }
    });

var app = builder.Build();

app.MapGrpcService<PulseBusGrpcService>();

app.MapGet("/", () => "PulseBus gRPC endpoint active.");

app.Run();