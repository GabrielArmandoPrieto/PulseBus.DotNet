using PulseBus.DotNet.Abstractions.Envelopes;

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
}