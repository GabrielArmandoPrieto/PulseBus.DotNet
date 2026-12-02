using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using PulseBus.DotNet.Grpc.Mapping;
using PulseBus.DotNet.Grpc.Options;
using GrpcHandlingOutcome = PulseBus.DotNet.Grpc.Contracts.HandlingOutcome;

namespace PulseBus.DotNet.Grpc.Server;

/// <summary>
/// Delegate that resolves and executes the message handler for a given envelope category/payload type.
/// Wire this to your bus dispatcher / handler registry in DependencyInjection.
/// </summary>
public delegate Task<MessageHandlingResult> EnvelopeDispatchDelegate(
    EnvelopeRequest request,
    GrpcEnvelopeMapper mapper,
    CancellationToken cancellationToken);

public sealed class PulseBusGrpcService : PulseBusTransport.PulseBusTransportBase
{
    private readonly GrpcEnvelopeMapper _mapper;
    private readonly EnvelopeDispatchDelegate _dispatchAsync;
    private readonly IOptionsMonitor<GrpcServerOptions> _optionsMonitor;
    private readonly ILogger<PulseBusGrpcService> _logger;

    #region [ Constructor ]
    public PulseBusGrpcService(
        GrpcEnvelopeMapper mapper,
        EnvelopeDispatchDelegate dispatchAsync,
        IOptionsMonitor<GrpcServerOptions> optionsMonitor,
        ILogger<PulseBusGrpcService> logger)
    {
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _dispatchAsync = dispatchAsync ?? throw new ArgumentNullException(nameof(dispatchAsync));
        _optionsMonitor = optionsMonitor ?? throw new ArgumentNullException(nameof(optionsMonitor));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ Publish ]
    public override async Task<PublishResponse> Publish(
        EnvelopeRequest request,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);

        var options = _optionsMonitor.CurrentValue;
        ValidateWebhookRequestIfNeeded(options, context);

        _logger.LogDebug(
            "Received gRPC message {MessageId} (Category={Category}, Attempt={AttemptCount}).",
            request.MessageId,
            request.Category,
            request.AttemptCount);

        try
        {
            var result = await _dispatchAsync(request, _mapper, context.CancellationToken)
                .ConfigureAwait(false);

            return _mapper.ToPublishResponse(request.MessageId, result);
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            var isDeadlineExceeded = context.Deadline != DateTime.MaxValue && DateTime.UtcNow >= context.Deadline;
            var statusCode = isDeadlineExceeded ? StatusCode.DeadlineExceeded : StatusCode.Cancelled;
            var detail = isDeadlineExceeded
                ? "Request deadline exceeded while processing message."
                : "Request cancelled by client.";

            _logger.LogWarning(
                "gRPC processing cancelled for message {MessageId} (Category={Category}, StatusCode={StatusCode}).",
                request.MessageId,
                request.Category,
                statusCode);

            throw new RpcException(new Status(statusCode, detail));
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Unhandled error processing gRPC message {MessageId} (Category={Category}).",
                request.MessageId,
                request.Category);

            if (options.RouteInvalidEnvelopesToDeadLetter)
            {
                var detail = options.EnableDetailedErrors ? ex.Message : "Handler execution failed.";
                return new PublishResponse
                {
                    MessageId = request.MessageId ?? string.Empty,
                    Outcome = GrpcHandlingOutcome.DeadLetter,
                    Reason = detail
                };
            }

            var statusDetail = options.EnableDetailedErrors
                ? ex.Message
                : "Internal error while processing message.";

            throw new RpcException(new Status(StatusCode.Internal, statusDetail));
        }
    }
    #endregion

    #region [ PublishStream ]
    public override async Task<BatchPublishResponse> PublishStream(
        IAsyncStreamReader<EnvelopeRequest> requestStream,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(requestStream);

        var batchResponse = new BatchPublishResponse();

        await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken)
            .ConfigureAwait(false))
        {
            var itemResponse = await Publish(request, context).ConfigureAwait(false);
            batchResponse.Results.Add(itemResponse);
        }

        return batchResponse;
    }
    #endregion

    #region [ ValidateWebhookRequestIfNeeded ]
    private static void ValidateWebhookRequestIfNeeded(
        GrpcServerOptions options,
        ServerCallContext context)
    {
        if (string.IsNullOrWhiteSpace(options.ExpectedWebhookSignature))
        {
            return;
        }

        var providedSignature = context.RequestHeaders
            .GetValue("x-pulsebus-webhook-signature");

        if (!string.Equals(providedSignature, options.ExpectedWebhookSignature, StringComparison.Ordinal))
        {
            throw new RpcException(new Status(StatusCode.Unauthenticated, "Invalid webhook signature."));
        }
    }
    #endregion
}