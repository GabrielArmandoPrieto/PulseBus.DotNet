namespace PulseBus.DotNet.Abstractions.Exceptions;

// Base exception for bus-level errors while keeping handler/domain exceptions separate.
public class PulseBusException : Exception
{
    #region [ Properties ]
    public string? MessageId { get; init; }

    public string? Category { get; init; }
    #endregion

    #region [ Constructor ]
    public PulseBusException(string message) : base(message) { }

    public PulseBusException(string message, Exception innerException) : base(message, innerException) { } 
    #endregion
}