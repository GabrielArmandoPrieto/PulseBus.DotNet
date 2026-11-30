using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Abstractions;

public interface IMessageHandler<T>
{
    Task<MessageHandlingResult> HandleAsync(MessageEnvelope<T> envelope, CancellationToken cancellationToken = default);
}