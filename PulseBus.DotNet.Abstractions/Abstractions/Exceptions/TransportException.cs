namespace PulseBus.DotNet.Abstractions.Exceptions;

// Represents broker connection, network, or transport-layer failures.
public sealed class TransportException : PulseBusException
{
    #region [ Properties ]
    public bool IsTransient { get; init; } = true;
    #endregion

    #region [ Constructor ]
    public TransportException(string message) : base(message) { }

    public TransportException(string message, Exception innerException) : base(message, innerException) { }
    #endregion
}