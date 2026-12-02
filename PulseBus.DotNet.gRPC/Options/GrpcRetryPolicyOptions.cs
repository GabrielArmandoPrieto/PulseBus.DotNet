using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Grpc.Options;

public sealed record GrpcPublishOutcome(
    bool Succeeded,
    bool ShouldRetry,
    bool IsDeadLetter,
    string? Reason,
    TimeSpan? SuggestedRetryDelay);

public sealed class GrpcRetryPolicyOptions
{
    #region [ Properties ]
    public const string SectionName = "PulseBus:Grpc:RetryPolicy";

    public int MaxRetryAttempts { get; set; } = 3;

    public TimeSpan FallbackRetryDelay { get; set; } = TimeSpan.FromSeconds(2); 
    #endregion
}

public static class EnvelopeRetryExtensions
{
    #region [ WithNextAttempt ]
    // Creates a cloned envelope with an incremented attempt count for retry dispatch.
    public static MessageEnvelope<T> WithNextAttempt<T>(this MessageEnvelope<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);

        return new MessageEnvelope<T>
        {
            MessageId = source.MessageId,
            CorrelationId = source.CorrelationId,
            Category = source.Category,
            Payload = source.Payload,
            AttemptCount = source.AttemptCount + 1
        };
    } 
    #endregion
}

public sealed class GrpcDeadLetterOptions<T>
{
    #region [ Properties ]
    public OnDeadLetterAsync<T>? OnDeadLetter { get; set; } 
    #endregion
}