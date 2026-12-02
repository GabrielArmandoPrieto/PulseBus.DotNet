using System.Diagnostics;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Grpc.Options;

namespace PulseBus.DotNet.Grpc.Interceptors;

public sealed class PulseBusServerInterceptor : Interceptor
{
    private readonly IOptionsMonitor<GrpcServerOptions> _optionsMonitor;
    private readonly ILogger<PulseBusServerInterceptor> _logger;

    #region [ Constructor ]
    public PulseBusServerInterceptor(
        IOptionsMonitor<GrpcServerOptions> optionsMonitor,
        ILogger<PulseBusServerInterceptor> logger)
    {
        _optionsMonitor = optionsMonitor ?? throw new ArgumentNullException(nameof(optionsMonitor));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ UnaryServerHandler ]
    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        var correlationId = context.RequestHeaders
            .GetValue(PulseBusClientInterceptor.CorrelationIdHeader)
            ?? Activity.Current?.Id
            ?? context.GetHttpContext()?.TraceIdentifier
            ?? Guid.NewGuid().ToString("N");

        var channelType = context.RequestHeaders
            .GetValue("x-pulsebus-channel-type")
            ?? "Unspecified";

        using var scope = _logger.BeginScope(new Dictionary<string, object?>
        {
            ["CorrelationId"] = correlationId,
            ["ChannelType"] = channelType,
            ["GrpcMethod"] = context.Method
        });

        var stopwatch = Stopwatch.StartNew();

        try
        {
            var response = await continuation(request, context).ConfigureAwait(false);
            stopwatch.Stop();

            _logger.LogDebug(
                "gRPC server handled {Method} in {ElapsedMs} ms.",
                context.Method,
                stopwatch.ElapsedMilliseconds);

            return response;
        }
        catch (RpcException)
        {
            stopwatch.Stop();
            throw;
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            stopwatch.Stop();
            throw new RpcException(new Status(StatusCode.Cancelled, "Request cancelled by client."));
        }
        catch (Exception ex)
        {
            stopwatch.Stop();
            _logger.LogError(
                ex,
                "Unhandled exception in gRPC server method {Method} after {ElapsedMs} ms.",
                context.Method,
                stopwatch.ElapsedMilliseconds);

            var detail = _optionsMonitor.CurrentValue.EnableDetailedErrors
                ? ex.Message
                : "Internal gRPC server error.";

            throw new RpcException(new Status(StatusCode.Internal, detail));
        }
    } 
    #endregion
}