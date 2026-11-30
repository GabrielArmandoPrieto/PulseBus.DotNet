using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Abstractions;

public interface IMessageSubscriber
{
    Task SubscribeAsync<T>(
        string category,
        IMessageHandler<T> handler,
        CancellationToken cancellationToken = default);
}