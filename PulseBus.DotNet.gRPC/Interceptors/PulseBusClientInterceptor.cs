using System.Diagnostics;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.Extensions.Logging;

namespace PulseBus.DotNet.Grpc.Interceptors;

public sealed class PulseBusClientInterceptor : Interceptor
{
    public const string CorrelationIdHeader = "x-pulsebus-correlation-id";
    public const string TenantIdHeader = "x-pulsebus-tenant-id";

    private readonly ILogger<PulseBusClientInterceptor> _logger;

    #region [ Constructor ]
    public PulseBusClientInterceptor(ILogger<PulseBusClientInterceptor> logger)
    {
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ AsyncUnaryCall ]
    public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
        TRequest request,
        ClientInterceptorContext<TRequest, TResponse> context,
        AsyncUnaryCallContinuation<TRequest, TResponse> continuation)
    {
        var updatedContext = AttachTraceHeaders(context);
        var stopwatch = Stopwatch.StartNew();

        var call = continuation(request, updatedContext);

        return new AsyncUnaryCall<TResponse>(
            HandleResponseAsync(call.ResponseAsync, context.Method.FullName, stopwatch),
            call.ResponseHeadersAsync,
            call.GetStatus,
            call.GetTrailers,
            call.Dispose);
    }
    #endregion

    #region [ AsyncClientStreamingCall ]
    public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context,
        AsyncClientStreamingCallContinuation<TRequest, TResponse> continuation)
    {
        var updatedContext = AttachTraceHeaders(context);
        return continuation(updatedContext);
    }
    #endregion

    #region [ AttachTraceHeaders ]
    private static ClientInterceptorContext<TRequest, TResponse> AttachTraceHeaders<TRequest, TResponse>(
        ClientInterceptorContext<TRequest, TResponse> context)
    where TRequest : class
    where TResponse : class
    {
        var options = context.Options;
        var headers = options.Headers ?? new Metadata();

        if (!headers.Any(h => string.Equals(h.Key, CorrelationIdHeader, StringComparison.OrdinalIgnoreCase)))
        {
            var traceId = Activity.Current?.Id ?? Guid.NewGuid().ToString("N");
            headers.Add(CorrelationIdHeader, traceId);
        }

        var newOptions = options.WithHeaders(headers);
        return new ClientInterceptorContext<TRequest, TResponse>(
            context.Method,
            context.Host,
            newOptions);
    }
    #endregion

    #region [ HandleResponseAsync ]
        private async Task<TResponse> HandleResponseAsync<TResponse>(
        Task<TResponse> responseTask,
        string methodName,
        Stopwatch stopwatch)
    {
        try
        {
            var response = await responseTask.ConfigureAwait(false);
            stopwatch.Stop();

            _logger.LogDebug(
                "gRPC client call {Method} completed in {ElapsedMs} ms.",
                methodName,
                stopwatch.ElapsedMilliseconds);

            return response;
        }
        catch (RpcException ex)
        {
            stopwatch.Stop();
            _logger.LogWarning(
                ex,
                "gRPC client call {Method} failed with {StatusCode} after {ElapsedMs} ms.",
                methodName,
                ex.StatusCode,
                stopwatch.ElapsedMilliseconds);
            throw;
        }
    } 
    #endregion
}