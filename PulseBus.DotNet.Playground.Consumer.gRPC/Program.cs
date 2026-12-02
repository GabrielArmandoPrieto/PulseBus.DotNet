using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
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
    (scopedServices, request, mapper, cancellationToken) =>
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
                    return Task.FromResult(MessageHandlingResult.Success());
                }

            case "orders.retry-test":
                {
                    _ = mapper.ToMessageEnvelope<OrderCreatedPayload>(request);
                    return Task.FromResult(
                        MessageHandlingResult.Retry("Simulated transient failure", TimeSpan.FromSeconds(2)));
                }

            case "orders.deadletter-test":
                {
                    _ = mapper.ToMessageEnvelope<OrderCreatedPayload>(request);
                    return Task.FromResult(
                        MessageHandlingResult.DeadLetter("Simulated poison message"));
                }

            default:
                return Task.FromResult(
                    MessageHandlingResult.DeadLetter($"Unknown category '{request.Category}'."));
        }
    });


var app = builder.Build();

app.MapGrpcService<PulseBusGrpcService>();

app.MapGet("/", () => "PulseBus gRPC endpoint active.");

app.Run();

public sealed record OrderCreatedPayload(Guid OrderId, decimal Total);