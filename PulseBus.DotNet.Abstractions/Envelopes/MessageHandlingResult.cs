namespace PulseBus.DotNet.Abstractions.Envelopes;

public enum HandlingOutcome
{
    Succeeded,
    Retry,
    DeadLetter
}

public sealed class MessageHandlingResult
{
    #region [ Properties ]
    public HandlingOutcome Outcome { get; init; }

    public string? Reason { get; init; }

    // Optional explicit delay override before the next retry attempt.
    public TimeSpan? RetryAfter { get; init; }
    #endregion

    #region [ Success ]
    public static MessageHandlingResult Success() => new() { Outcome = HandlingOutcome.Succeeded };
    #endregion

    #region [ Retry ]
    public static MessageHandlingResult Retry(string? reason = null, TimeSpan? retryAfter = null) => new() { Outcome = HandlingOutcome.Retry, Reason = reason, RetryAfter = retryAfter };
    #endregion

    #region [ DeadLetter ]
    public static MessageHandlingResult DeadLetter(string? reason = null) => new() { Outcome = HandlingOutcome.DeadLetter, Reason = reason }; 
    #endregion
}