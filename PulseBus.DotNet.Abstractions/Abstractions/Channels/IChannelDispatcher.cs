using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Channels;

public enum ChannelType
{
    Webhook,
    Tcp
}

public interface IChannelDispatcher<T>
{
    ChannelType Channel { get; }

    Task<MessageHandlingResult> DispatchAsync(MessageEnvelope<T> envelope, CancellationToken cancellationToken = default);
}