using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.RabbitMQ.Publishing;

public interface IRabbitMqRetryPublisher
{
    Task PublishRetryAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        TimeSpan delay,
        CancellationToken cancellationToken = default);

    Task PublishDeadLetterAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        CancellationToken cancellationToken = default);

    Task PublishDeadLetterAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        OnDeadLetterAsync<TPayload>? onDeadLetter,
        DeadLetterOrigin origin = DeadLetterOrigin.ConsumerRejected,
        string? reason = null,
        CancellationToken cancellationToken = default);
}