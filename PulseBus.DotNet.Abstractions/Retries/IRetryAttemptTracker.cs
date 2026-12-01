namespace PulseBus.DotNet.Abstractions.Retries;

/// <summary>
/// Tracks retry attempts outside the consumer process so counts survive restarts and scale across instances.
/// </summary>
public interface IRetryAttemptTracker
{
    Task<int> IncrementAndGetAsync(
        Guid messageId,
        string? tenantId,
        TimeSpan ttl,
        CancellationToken cancellationToken = default);

    Task ResetAsync(
        Guid messageId,
        string? tenantId,
        CancellationToken cancellationToken = default);
}