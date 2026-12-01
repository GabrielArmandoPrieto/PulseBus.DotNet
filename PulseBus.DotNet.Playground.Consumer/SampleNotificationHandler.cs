using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Playground.Consumer;

// Sample consumer handler that logs incoming envelopes and acknowledges processing.
public sealed class SampleNotificationHandler : IMessageHandler<SampleNotificationPayload>
{
    public Task<MessageHandlingResult> HandleAsync(
        MessageEnvelope<SampleNotificationPayload> envelope,
        CancellationToken cancellationToken = default)
    {
        Console.WriteLine(
            $"[Received] MessageId={envelope.MessageId} | Tenant={envelope.TenantId} | " +
            $"Category={envelope.Category} | Attempt={envelope.AttemptCount} | " +
            $"Student={envelope.Payload?.StudentCode} | Channel={envelope.Payload?.Channel} | " +
            $"Text={envelope.Payload?.Message}");

        return Task.FromResult(MessageHandlingResult.Retry("Failing Test", TimeSpan.FromSeconds(3)));
        //return Task.FromResult(MessageHandlingResult.DeadLetter());
        //return Task.FromResult(MessageHandlingResult.Success());
    }
}