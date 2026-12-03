using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Playground.Common;
using PulseBus.DotNet.Playground.Producer;
using PulseBus.DotNet.RabbitMQ.Options;
using PulseBus.DotNet.RabbitMQ.Publishing;
using RabbitMQ.Client;

// Give local broker containers a brief moment when started together in a multi-startup profile.
await Task.Delay(3500);

var configurationBuilder = new ConfigurationBuilder();
configurationBuilder.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);
var configuration = configurationBuilder.Build();

OnDeadLetterAsync<SampleNotificationPayload> onDeadLetter = async (context, ct) =>
{
    Console.WriteLine(
        $"[Producer DeadLetter] MessageId={context.Envelope.MessageId} | Tenant={context.Envelope.TenantId} | Origin={context.Origin} | Attempt={context.AttemptCount} | Reason={context.Reason ?? "none"}");

    // Persist failed message state or write audit record on the producer side.
    await Task.CompletedTask;
};

var services = new ServiceCollection();
services.AddOptions<RabbitMqDeadLetterOptions<SampleNotificationPayload>>()
    .Configure(options =>
    {
        options.OnDeadLetter = onDeadLetter;
    });

await using var serviceProvider = services.BuildServiceProvider();

await using var connectionProvider = PlaygroundCommon.GetRabittProvider(configuration);
var publisher = new RabbitMqMessagePublisher(connectionProvider);

// Create a channel and retry/dead-letter publisher wired to the DI options and dead-letter callback.
await using var channel = await connectionProvider.GetConnectionAsync().ConfigureAwait(false)
    is IConnection connection
    ? await connection.CreateChannelAsync().ConfigureAwait(false)
    : throw new InvalidOperationException("Unable to acquire RabbitMQ connection.");

var retryOptions = new RabbitMqRetryOptions
{
    MainExchangeName = "pulsebus.topic",
    RetryExchangeName = "pulsebus.retry",
    DeadLetterExchangeName = "pulsebus.dlx",
};

using var retryPublisher = new RabbitMqRetryPublisher(channel, retryOptions, serviceProvider);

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

try
{
    await publisher.PublishAsync(envelope, cts.Token);
    Console.WriteLine($"Published MessageId: {envelope.MessageId} | Category: {envelope.Category} | Section: {RabbitMqOptions.SectionName}");
}
catch (Exception ex)
{
    // Route to dead-letter exchange and invoke the configured producer-side callback inside RabbitMqRetryPublisher.
    await retryPublisher.PublishDeadLetterAsync(
        envelope,
        routingKey: envelope.Category,
        onDeadLetter: onDeadLetter,
        origin: DeadLetterOrigin.RetryExhausted,
        reason: ex.Message,
        cancellationToken: cts.Token);
}