namespace PulseBus.DotNet.Abstractions.Envelopes;

public sealed record QueryResult<T>(
    bool IsSuccess,
    T? Data,
    string? ErrorCode = null,
    string? ErrorMessage = null)
{
    #region [ Success ]
        public static QueryResult<T> Success(T data) =>
        new(IsSuccess: true, Data: data);
    #endregion

    #region [ Failure ]
        public static QueryResult<T> Failure(string errorCode, string errorMessage) =>
        new(IsSuccess: false, Data: default, ErrorCode: errorCode, ErrorMessage: errorMessage); 
    #endregion
}