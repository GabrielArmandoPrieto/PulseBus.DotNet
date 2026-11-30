namespace PulseBus.DotNet.Abstractions.Channels;

public sealed class ChannelTarget
{
    public ChannelType ChannelType { get; init; } = ChannelType.Tcp;

    // Host:port for internal Tcp sockets, or full URL for HTTP Webhook endpoints.
    public required string Endpoint { get; init; }

    public int TimeoutMilliseconds { get; init; } = 5000;
}