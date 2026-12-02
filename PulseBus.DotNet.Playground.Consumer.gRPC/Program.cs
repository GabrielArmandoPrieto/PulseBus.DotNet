using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.DependencyInjection;
using PulseBus.DotNet.Grpc.Server;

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
    async (scopedServices, request, mapper, cancellationToken) =>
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
    });

var app = builder.Build();

app.MapGrpcService<PulseBusGrpcService>();

app.MapGet("/", () => "PulseBus gRPC endpoint active.");

app.Run();

public sealed record OrderCreatedPayload(Guid OrderId, decimal Total);