using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Playground.Common;
using PulseBus.DotNet.Playground.Producer;
using PulseBus.DotNet.RabbitMQ.Publishing;

// Give local broker containers a brief moment when started together in a multi-startup profile.
await Task.Delay(3500);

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

using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

await publisher.PublishAsync(envelope, cts.Token);

Console.WriteLine($"Published MessageId: {envelope.MessageId} | Category: {envelope.Category}");