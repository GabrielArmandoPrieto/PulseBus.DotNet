namespace PulseBus.DotNet.Abstractions.Options;

public enum RetryBackoffStrategy
{
    Fixed,
    Linear,
    Exponential
}

public sealed class RetryPolicy
{
    #region [ Properties ]
    public int MaxAttempts { get; init; } = 3;
    public TimeSpan InitialDelay { get; init; } = TimeSpan.FromSeconds(2);
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromSeconds(30);
    public RetryBackoffStrategy BackoffStrategy { get; init; } = RetryBackoffStrategy.Exponential;
    #endregion

    #region [ GetDelayForAttempt ]
    // Computes retry delay based on a 1-based attempt number.
    public TimeSpan GetDelayForAttempt(int attemptNumber)
    {
        if (attemptNumber <= 1)
        {
            return Clamp(InitialDelay);
        }

        var delay = BackoffStrategy switch
        {
            RetryBackoffStrategy.Fixed => InitialDelay,
            RetryBackoffStrategy.Linear => TimeSpan.FromMilliseconds(
                InitialDelay.TotalMilliseconds * attemptNumber),
            RetryBackoffStrategy.Exponential => TimeSpan.FromMilliseconds(
                InitialDelay.TotalMilliseconds * Math.Pow(2, attemptNumber - 1)),
            _ => InitialDelay
        };

        return Clamp(delay);
    }
    #endregion

    #region [ Clamp ]
    private TimeSpan Clamp(TimeSpan value) =>
    value > MaxDelay ? MaxDelay : value; 
    #endregion
}