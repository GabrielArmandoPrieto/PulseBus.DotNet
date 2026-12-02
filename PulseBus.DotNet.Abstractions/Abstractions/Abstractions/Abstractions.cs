using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Abstractions;

public enum DeadLetterOrigin
{
    ConsumerRejected = 0,
    RetryExhausted = 1
}

public sealed record DeadLetterContext<T>(
    MessageEnvelope<T> Envelope,
    DeadLetterOrigin Origin,
    string? Reason,
    int AttemptCount);

// Delegate invoked when a message reaches DeadLetter on the producer side.
public delegate Task OnDeadLetterAsync<T>(
    DeadLetterContext<T> context,
    CancellationToken cancellationToken);