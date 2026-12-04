using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Kafka.DependencyInjection;

await Task.Delay(3500);

var builder = Host.CreateApplicationBuilder(args);
builder.Configuration.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);

builder.Services.AddPulseBusKafkaProducer(builder.Configuration);

using var host = builder.Build();
await host.StartAsync();

using var scope = host.Services.CreateScope();
var publisher = scope.ServiceProvider.GetRequiredService<IMessagePublisher>();

var correlationId = Guid.NewGuid().ToString("N");

// 1. Mensaje normal
await publisher.PublishAsync(new MessageEnvelope<TestNotificationPayload>
{
    CorrelationId = correlationId,
    Category = "notifications.test",
    Payload = new TestNotificationPayload("STU-2026-001", "Kafka normal test", ForceDeadLetter: false)
});

// 2. Mensaje para probar DeadLetter
await publisher.PublishAsync(new MessageEnvelope<TestNotificationPayload>
{
    CorrelationId = correlationId,
    Category = "notifications.test",
    Payload = new TestNotificationPayload("STU-2026-002", "Kafka DLQ test", ForceDeadLetter: true)
});

await host.StopAsync();

public sealed record TestNotificationPayload(string StudentCode, string Message, bool ForceDeadLetter);