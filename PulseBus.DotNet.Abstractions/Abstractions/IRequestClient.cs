using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Abstractions;

public interface IRequestClient
{
    Task<QueryResult<TResponse>> RequestAsync<TRequest, TResponse>(
        MessageEnvelope<TRequest> request,
        CancellationToken cancellationToken = default);
}