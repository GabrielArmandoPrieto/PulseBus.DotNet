using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using PulseBus.DotNet.Grpc.Mapping;
using PulseBus.DotNet.Grpc.Options;

namespace PulseBus.DotNet.Grpc.Publishing;

public sealed class GrpcRequestClient : IRequestClient
{
    private const string ChannelTypeHeader = "x-pulsebus-channel-type";
    private const string WebhookPathHeader = "x-pulsebus-webhook-path";
    private const string WebhookSignatureHeader = "x-pulsebus-webhook-signature";

    private readonly PulseBusTransport.PulseBusTransportClient _client;
    private readonly GrpcEnvelopeMapper _mapper;
    private readonly IOptionsMonitor<GrpcClientOptions> _optionsMonitor;
    private readonly IOptionsMonitor<GrpcPublisherOptions> _publisherOptionsMonitor;
    private readonly ILogger<GrpcRequestClient> _logger;

    #region [ Constructor ]
    public GrpcRequestClient(
        PulseBusTransport.PulseBusTransportClient client,
        GrpcEnvelopeMapper mapper,
        IOptionsMonitor<GrpcClientOptions> optionsMonitor,
        IOptionsMonitor<GrpcPublisherOptions> publisherOptionsMonitor,
        ILogger<GrpcRequestClient> logger)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _optionsMonitor = optionsMonitor ?? throw new ArgumentNullException(nameof(optionsMonitor));
        _publisherOptionsMonitor = publisherOptionsMonitor ?? throw new ArgumentNullException(nameof(publisherOptionsMonitor));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ RequestAsync ]
    public async Task<QueryResult<TResponse>> RequestAsync<TRequest, TResponse>(
        MessageEnvelope<TRequest> request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        var options = _optionsMonitor.CurrentValue;
        var publisherOptions = _publisherOptionsMonitor.CurrentValue;
        var envelopeRequest = _mapper.ToEnvelopeRequest(request);
        var effectiveTimeout = ResolveEffectiveTimeout(options, publisherOptions);
        var callOptions = BuildCallOptions(options, effectiveTimeout, cancellationToken);

        _logger.LogDebug(
            "Sending gRPC request {MessageId} (Category={Category}, ChannelType={ChannelType}).",
            envelopeRequest.MessageId,
            envelopeRequest.Category,
            options.ChannelType);

        try
        {
            var response = await _client.RequestAsync(envelopeRequest, callOptions).ConfigureAwait(false);
            return _mapper.ToQueryResult<TResponse>(response);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(
                $"gRPC request cancelled for message {envelopeRequest.MessageId}.",
                ex,
                cancellationToken);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
        {
            var reason = $"gRPC request deadline exceeded after {effectiveTimeout}.";

            _logger.LogWarning(
                ex,
                "gRPC request timed out for message {MessageId} after {Timeout}.",
                envelopeRequest.MessageId,
                effectiveTimeout);

            return QueryResult<TResponse>.Failure("DEADLINE_EXCEEDED", reason);
        }
        catch (RpcException ex)
        {
            _logger.LogError(
                ex,
                "gRPC request failed with status {StatusCode} for message {MessageId}.",
                ex.StatusCode,
                envelopeRequest.MessageId);

            return QueryResult<TResponse>.Failure(ex.StatusCode.ToString(), ex.Status.Detail);
        }
    }
    #endregion

    #region [ ResolveEffectiveTimeout ]
    private static TimeSpan ResolveEffectiveTimeout(
        GrpcClientOptions options,
        GrpcPublisherOptions publisherOptions) =>
        publisherOptions.CallTimeout > TimeSpan.Zero
            ? publisherOptions.CallTimeout
            : options.DefaultTimeout;
    #endregion

    #region [ BuildCallOptions ]
    private static CallOptions BuildCallOptions(
        GrpcClientOptions options,
        TimeSpan effectiveTimeout,
        CancellationToken cancellationToken)
    {
        var headers = new Metadata
        {
            { ChannelTypeHeader, options.ChannelType.ToString() }
        };

        if (!string.IsNullOrWhiteSpace(options.WebhookPath))
        {
            headers.Add(WebhookPathHeader, options.WebhookPath);
        }

        if (!string.IsNullOrWhiteSpace(options.WebhookSignature))
        {
            headers.Add(WebhookSignatureHeader, options.WebhookSignature);
        }

        DateTime? deadline = effectiveTimeout > TimeSpan.Zero
            ? DateTime.UtcNow.Add(effectiveTimeout)
            : null;

        return new CallOptions(
            headers: headers,
            deadline: deadline,
            cancellationToken: cancellationToken);
    }
    #endregion
}