namespace PulseBus.DotNet.Abstractions.Envelopes;

public enum MessageStatus
{
    Pending,
    Processing,
    Processed,
    Failed,
    DeadLettered
}