using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using PulseBus.DotNet.Grpc.Mapping;
using PulseBus.DotNet.Grpc.Options;

namespace PulseBus.DotNet.Grpc.Publishing;

public sealed class GrpcMessagePublisher : IMessagePublisher
{
    private const string ChannelTypeHeader = "x-pulsebus-channel-type";
    private const string WebhookPathHeader = "x-pulsebus-webhook-path";
    private const string WebhookSignatureHeader = "x-pulsebus-webhook-signature";

    private readonly PulseBusTransport.PulseBusTransportClient _client;
    private readonly GrpcEnvelopeMapper _mapper;
    private readonly IOptionsMonitor<GrpcClientOptions> _optionsMonitor;
    private readonly IOptionsMonitor<GrpcPublisherOptions> _publisherOptionsMonitor;
    private readonly IOptionsMonitor<GrpcRetryPolicyOptions> _retryOptionsMonitor;
    private readonly IServiceProvider _serviceProvider;
    private readonly ILogger<GrpcMessagePublisher> _logger;

    #region [ Constructor ]
    public GrpcMessagePublisher(
        PulseBusTransport.PulseBusTransportClient client,
        GrpcEnvelopeMapper mapper,
        IOptionsMonitor<GrpcClientOptions> optionsMonitor,
        IOptionsMonitor<GrpcPublisherOptions> publisherOptionsMonitor,
        IOptionsMonitor<GrpcRetryPolicyOptions> retryOptionsMonitor,
        IServiceProvider serviceProvider,
        ILogger<GrpcMessagePublisher> logger)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _optionsMonitor = optionsMonitor ?? throw new ArgumentNullException(nameof(optionsMonitor));
        _publisherOptionsMonitor = publisherOptionsMonitor ?? throw new ArgumentNullException(nameof(publisherOptionsMonitor));
        _retryOptionsMonitor = retryOptionsMonitor ?? throw new ArgumentNullException(nameof(retryOptionsMonitor));
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ PublishAsync ]
    public async Task PublishAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var currentEnvelope = envelope;
        var retryCount = 0;

        while (true)
        {
            var options = _optionsMonitor.CurrentValue;
            var publisherOptions = _publisherOptionsMonitor.CurrentValue;
            var retryOptions = _retryOptionsMonitor.CurrentValue;
            var request = _mapper.ToEnvelopeRequest(currentEnvelope);
            var effectiveTimeout = ResolveEffectiveTimeout(options, publisherOptions);
            var callOptions = BuildCallOptions(options, effectiveTimeout, cancellationToken);

            _logger.LogDebug(
                "Publishing message {MessageId} (Attempt={Attempt}, Category={Category}, ChannelType={ChannelType}) via gRPC.",
                request.MessageId,
                request.AttemptCount,
                request.Category,
                options.ChannelType);

            try
            {
                var response = await _client.PublishAsync(request, callOptions).ConfigureAwait(false);
                var result = _mapper.ToMessageHandlingResult(response);

                switch (result.Outcome)
                {
                    case PulseBus.DotNet.Abstractions.Envelopes.HandlingOutcome.Succeeded:
                        return;

                    case PulseBus.DotNet.Abstractions.Envelopes.HandlingOutcome.Retry:
                        retryCount++;

                        if (retryCount > retryOptions.MaxRetryAttempts)
                        {
                            // Escalate to DeadLetter once retry attempts are exhausted instead of throwing.
                            await HandleDeadLetterAsync(
                                currentEnvelope,
                                DeadLetterOrigin.RetryExhausted,
                                result.Reason,
                                request.AttemptCount,
                                cancellationToken).ConfigureAwait(false);
                            return;
                        }

                        // Use pattern matching because TimeSpan.Zero is a static readonly field rather than a constant.
                        var delay = result.RetryAfter is TimeSpan suggestedDelay && suggestedDelay > TimeSpan.Zero
                            ? suggestedDelay
                            : retryOptions.FallbackRetryDelay;

                        _logger.LogWarning(
                            "gRPC consumer requested retry for message {MessageId} (Retry={RetryCount}/{MaxRetries}, DelayMs={DelayMs}, Reason={Reason}).",
                            request.MessageId,
                            retryCount,
                            retryOptions.MaxRetryAttempts,
                            delay.TotalMilliseconds,
                            result.Reason ?? "none");

                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);

                        // Increment attempt metadata before re-dispatching the envelope.
                        currentEnvelope = IncrementAttempt(currentEnvelope);
                        break;

                    case PulseBus.DotNet.Abstractions.Envelopes.HandlingOutcome.DeadLetter:
                        await HandleDeadLetterAsync(
                            currentEnvelope,
                            DeadLetterOrigin.ConsumerRejected,
                            result.Reason,
                            request.AttemptCount,
                            cancellationToken).ConfigureAwait(false);
                        return;

                    default:
                        throw new InvalidOperationException(
                            $"Message {request.MessageId} returned unhandled outcome {result.Outcome}.");
                }
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(
                    $"gRPC publish cancelled for message {request.MessageId}.",
                    ex,
                    cancellationToken);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded)
            {
                var reason = $"gRPC call deadline exceeded after {effectiveTimeout}.";

                _logger.LogWarning(
                    ex,
                    "gRPC publish timed out for message {MessageId} after {Timeout}. Routing to DeadLetter without retry.",
                    request.MessageId,
                    effectiveTimeout);

                await HandleDeadLetterAsync(
                    currentEnvelope,
                    DeadLetterOrigin.RetryExhausted,
                    reason,
                    request.AttemptCount,
                    cancellationToken).ConfigureAwait(false);

                return;
            }
            catch (RpcException ex) when (IsTransientStatus(ex.StatusCode))
            {
                _logger.LogWarning(
                    ex,
                    "Transient gRPC status {StatusCode} while publishing message {MessageId}.",
                    ex.StatusCode,
                    request.MessageId);
                throw;
            }
            catch (RpcException ex)
            {
                _logger.LogError(
                    ex,
                    "gRPC publish failed with status {StatusCode} for message {MessageId}.",
                    ex.StatusCode,
                    request.MessageId);
                throw;
            }
        }
    }
    #endregion

    #region [ HandleDeadLetterAsync ]
    private async Task HandleDeadLetterAsync<T>(
        MessageEnvelope<T> envelope,
        DeadLetterOrigin origin,
        string? reason,
        int attemptCount,
        CancellationToken cancellationToken)
    {
        _logger.LogWarning(
            "Message {MessageId} (Category={Category}, Attempt={Attempt}) transitioned to DeadLetter via {Origin}. Reason={Reason}.",
            envelope.MessageId,
            envelope.Category,
            attemptCount,
            origin,
            reason ?? "none");

        var deadLetterOptions = _serviceProvider.GetService<IOptionsMonitor<GrpcDeadLetterOptions<T>>>()?.CurrentValue;
        var callback = deadLetterOptions?.OnDeadLetter;

        if (callback is null)
        {
            return;
        }

        var context = new DeadLetterContext<T>(
            Envelope: envelope,
            Origin: origin,
            Reason: reason,
            AttemptCount: attemptCount);

        // Execute producer-side callback (e.g., DB status update or audit log) without failing the publisher.
        try
        {
            await callback(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(
                ex,
                "DeadLetter callback failed for message {MessageId} (Origin={Origin}).",
                envelope.MessageId,
                origin);
        }
    }
    #endregion

    #region [ IncrementAttempt ]
    private static MessageEnvelope<T> IncrementAttempt<T>(MessageEnvelope<T> source)
    {
        ArgumentNullException.ThrowIfNull(source);

        // Construct a fresh envelope instance so the core MessageEnvelope<T> type stays unchanged.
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

    #region [ PublishStreamAsync ]
    public async Task<IReadOnlyList<PublishResponse>> PublishStreamAsync<T>(
        IEnumerable<MessageEnvelope<T>> envelopes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelopes);

        var options = _optionsMonitor.CurrentValue;
        var publisherOptions = _publisherOptionsMonitor.CurrentValue;
        var effectiveTimeout = ResolveEffectiveTimeout(options, publisherOptions);
        var callOptions = BuildCallOptions(options, effectiveTimeout, cancellationToken);
        var responses = new List<PublishResponse>();

        using var stream = _client.PublishStream(callOptions);

        foreach (var envelope in envelopes)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var request = _mapper.ToEnvelopeRequest(envelope);
            await stream.RequestStream.WriteAsync(request).ConfigureAwait(false);
        }

        await stream.RequestStream.CompleteAsync().ConfigureAwait(false);

        var batchResponse = await stream.ResponseAsync.ConfigureAwait(false);
        responses.AddRange(batchResponse.Results);

        return responses;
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

    #region [ IsTransientStatus ]
    private static bool IsTransientStatus(StatusCode statusCode) =>
        statusCode is StatusCode.Unavailable
            or StatusCode.ResourceExhausted
            or StatusCode.Aborted
            or StatusCode.Internal;
    #endregion
}
