using PulseBus.DotNet.Abstractions.Channels;

namespace PulseBus.DotNet.Abstractions.Envelopes;

public sealed class MessageEnvelope<T>
{
    #region [ Properties     ]
    public Guid MessageId { get; init; } = Guid.NewGuid();

    public string? CorrelationId { get; init; }

    public string? TenantId { get; init; }

    public required string Category { get; init; }

    public MessageStatus Status { get; set; } = MessageStatus.Pending;

    public int AttemptCount { get; set; }

    public DateTime CreatedAtUtc { get; init; } = DateTime.UtcNow;

    public required T Payload { get; init; }

    public Dictionary<string, string> Headers { get; init; } = new();

    // Optional target metadata for outbound Tcp or Webhook dispatch.
    public ChannelTarget? Target { get; init; }
    #endregion
}