using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Abstractions;

// Publishes message envelopes to the underlying transport without exposing broker APIs.
public interface IMessagePublisher
{
    Task PublishAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken = default);
}