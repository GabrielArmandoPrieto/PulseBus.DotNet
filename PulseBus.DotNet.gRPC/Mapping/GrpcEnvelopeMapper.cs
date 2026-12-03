using System.Text.Json;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using GrpcHandlingOutcome = PulseBus.DotNet.Grpc.Contracts.HandlingOutcome;
using AbstractionsHandlingOutcome = PulseBus.DotNet.Abstractions.Envelopes.HandlingOutcome;

namespace PulseBus.DotNet.Grpc.Mapping;

public sealed class GrpcEnvelopeMapper
{
    public const string DefaultJsonContentType = "application/json";

    private readonly JsonSerializerOptions _serializerOptions;

    #region [ Constructor ]
    public GrpcEnvelopeMapper(JsonSerializerOptions? serializerOptions = null)
    {
        _serializerOptions = serializerOptions ?? new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };
    }
    #endregion

    #region [ ToPublishResponse ]
    public PublishResponse ToPublishResponse(string messageId, MessageHandlingResult result)
    {
        ArgumentNullException.ThrowIfNull(result);

        var response = new PublishResponse
        {
            MessageId = messageId ?? string.Empty,
            Reason = result.Reason ?? string.Empty
        };

        switch (result.Outcome)
        {
            case AbstractionsHandlingOutcome.Succeeded:
                response.Outcome = GrpcHandlingOutcome.Succeeded;
                break;

            case AbstractionsHandlingOutcome.Retry:
                response.Outcome = GrpcHandlingOutcome.Retry;
                response.SuggestedRetryDelayMs = result.RetryAfter.HasValue
                    ? (long)Math.Max(0, result.RetryAfter.Value.TotalMilliseconds)
                    : 0;
                break;

            case AbstractionsHandlingOutcome.DeadLetter:
                response.Outcome = GrpcHandlingOutcome.DeadLetter;
                break;

            default:
                response.Outcome = GrpcHandlingOutcome.Unspecified;
                break;
        }

        return response;
    }
    #endregion

    #region [ ToMessageHandlingResult ]
    public MessageHandlingResult ToMessageHandlingResult(PublishResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        var reason = string.IsNullOrWhiteSpace(response.Reason) ? null : response.Reason;

        return response.Outcome switch
        {
            GrpcHandlingOutcome.Succeeded => MessageHandlingResult.Success(),

            GrpcHandlingOutcome.Retry => MessageHandlingResult.Retry(
                reason ?? "Retry requested by gRPC consumer",
                response.SuggestedRetryDelayMs > 0
                    ? TimeSpan.FromMilliseconds(response.SuggestedRetryDelayMs)
                    : null),

            GrpcHandlingOutcome.DeadLetter => MessageHandlingResult.DeadLetter(
                reason ?? "Routed to DeadLetter by gRPC consumer"),

            _ => MessageHandlingResult.DeadLetter(
                $"Unhandled gRPC handling outcome: {response.Outcome}")
        };
    }
    #endregion

    #region [ ToEnvelopeRequest ]
    public EnvelopeRequest ToEnvelopeRequest<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string? contentType = null)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var payloadBytes = envelope.Payload is null
            ? ReadOnlySpan<byte>.Empty
            : JsonSerializer.SerializeToUtf8Bytes(envelope.Payload, _serializerOptions);

        var createdAtUtc = DateTime.SpecifyKind(envelope.CreatedAtUtc, DateTimeKind.Utc);

        var request = new EnvelopeRequest
        {
            MessageId = envelope.MessageId.ToString(),
            CorrelationId = envelope.CorrelationId ?? string.Empty,
            TenantId = envelope.TenantId ?? string.Empty,
            Category = envelope.Category ?? string.Empty,
            AttemptCount = envelope.AttemptCount,
            CreatedAtUtc = Timestamp.FromDateTime(createdAtUtc),
            PayloadType = typeof(TPayload).FullName ?? typeof(TPayload).Name,
            ContentType = string.IsNullOrWhiteSpace(contentType)
                ? DefaultJsonContentType
                : contentType,
            Payload = ByteString.CopyFrom(payloadBytes)
        };

        if (envelope.Headers is { Count: > 0 })
        {
            foreach (var (key, value) in envelope.Headers)
            {
                if (!string.IsNullOrWhiteSpace(key) && value is not null)
                {
                    request.Headers[key] = value;
                }
            }
        }

        return request;
    }
    #endregion

    #region [ ToMessageEnvelope ]
    public MessageEnvelope<TPayload> ToMessageEnvelope<TPayload>(EnvelopeRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        TPayload? payload = default;
        if (!request.Payload.IsEmpty)
        {
            payload = JsonSerializer.Deserialize<TPayload>(
                request.Payload.Span,
                _serializerOptions);
        }

        var headers = new Dictionary<string, string>(request.Headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in request.Headers)
        {
            headers[key] = value;
        }

        var messageId = Guid.TryParse(request.MessageId, out var parsedId)
            ? parsedId
            : Guid.NewGuid();

        var createdAtUtc = request.CreatedAtUtc is not null
            ? request.CreatedAtUtc.ToDateTime()
            : DateTime.UtcNow;

        return new MessageEnvelope<TPayload>
        {
            MessageId = messageId,
            CorrelationId = string.IsNullOrWhiteSpace(request.CorrelationId) ? null : request.CorrelationId,
            TenantId = string.IsNullOrWhiteSpace(request.TenantId) ? null : request.TenantId,
            Category = request.Category,
            AttemptCount = request.AttemptCount,
            CreatedAtUtc = createdAtUtc,
            Headers = headers,
            Payload = payload!
        };
    }
    #endregion

    #region [ ToEnvelopeResponse ]
    public EnvelopeResponse ToEnvelopeResponse<TResponse>(
        EnvelopeRequest request,
        QueryResult<TResponse> result,
        string? contentType = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(result);

        var response = new EnvelopeResponse
        {
            MessageId = request.MessageId ?? string.Empty,
            CorrelationId = request.CorrelationId ?? string.Empty,
            IsSuccess = result.IsSuccess,
            ContentType = string.IsNullOrWhiteSpace(contentType)
                ? DefaultJsonContentType
                : contentType,
            ErrorCode = result.ErrorCode ?? string.Empty,
            ErrorMessage = result.ErrorMessage ?? string.Empty
        };

        if (result.IsSuccess && result.Data is not null)
        {
            var payloadBytes = JsonSerializer.SerializeToUtf8Bytes(result.Data, _serializerOptions);
            response.Payload = ByteString.CopyFrom(payloadBytes);
        }

        return response;
    }
    #endregion

    #region [ ToQueryResult ]
    public QueryResult<TResponse> ToQueryResult<TResponse>(EnvelopeResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        if (!response.IsSuccess)
        {
            var errorCode = string.IsNullOrWhiteSpace(response.ErrorCode)
                ? "QUERY_FAILED"
                : response.ErrorCode;

            var errorMessage = string.IsNullOrWhiteSpace(response.ErrorMessage)
                ? "gRPC query failed without error details."
                : response.ErrorMessage;

            return QueryResult<TResponse>.Failure(errorCode, errorMessage);
        }

        if (response.Payload.IsEmpty)
        {
            return QueryResult<TResponse>.Success(default!);
        }

        var data = JsonSerializer.Deserialize<TResponse>(
            response.Payload.Span,
            _serializerOptions);

        return QueryResult<TResponse>.Success(data!);
    }
    #endregion
}