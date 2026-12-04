using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Kafka.Consuming;
using PulseBus.DotNet.Kafka.DependencyInjection;
using PulseBus.DotNet.Kafka.Mapping;
using PulseBus.DotNet.Kafka.Options;

var builder = Host.CreateApplicationBuilder(args);
builder.Configuration.AddJsonFile("appsettings.json", optional: true, reloadOnChange: true);

builder.Services.Configure<KafkaDeadLetterOptions<TestNotificationPayload>>(options =>
{
    options.OnDeadLetter = async (context, cancellationToken) =>
    {
        Console.WriteLine(
            $"[Kafka DeadLetter] MessageId={context.Envelope.MessageId} | " +
            $"StudentCode={context.Envelope.Payload.StudentCode} | " +
            $"Origin={context.Origin} | " +
            $"Attempt={context.AttemptCount} | " +
            $"Reason={context.Reason ?? "none"}");
        await Task.CompletedTask;
    };
});

KafkaEnvelopeDispatchDelegate dispatchDelegate = (consumeResult, scopedServices, ct) =>
{
    var mapper = scopedServices.GetRequiredService<KafkaEnvelopeMapper>();
    var envelope = mapper.ToMessageEnvelope<TestNotificationPayload>(consumeResult.Message);

    if (envelope?.Payload is null)
    {
        return Task.FromResult(MessageHandlingResult.DeadLetter("Invalid or null payload."));
    }

    if (envelope.Payload.ForceDeadLetter)
    {
        return Task.FromResult(MessageHandlingResult.DeadLetter("Simulated poison message for DLQ test."));
    }

    Console.WriteLine($"[Kafka Handled] {envelope.Payload.StudentCode}: {envelope.Payload.Message}");
    return Task.FromResult(MessageHandlingResult.Success());
};

builder.Services.AddPulseBusKafkaConsumer(
    dispatchDelegate: dispatchDelegate,
    configuration: builder.Configuration,
    configureConsumerOptions: opts =>
    {
        opts.Topics = ["notifications.test"];
        opts.MaxRetryAttempts = 2;
    });

using var host = builder.Build();
await host.RunAsync();

public sealed record TestNotificationPayload(string StudentCode, string Message, bool ForceDeadLetter);