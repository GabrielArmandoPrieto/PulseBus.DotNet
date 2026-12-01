using System.Net.Http.Json;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Abstractions.Webhooks;

/// <summary>
/// Contract for dispatching message envelopes to HTTP/HTTPS webhook endpoints.
/// </summary>
public interface IWebhookDispatcher
{
    Task<MessageHandlingResult> DispatchAsync<T>(
        MessageEnvelope<T> envelope,
        Uri endpoint,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Dispatches envelopes over HTTP/HTTPS to webhook endpoints and maps responses to handling results.
/// </summary>
public sealed class HttpWebhookDispatcher : IWebhookDispatcher
{
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly string _clientName;

    public HttpWebhookDispatcher(
        IHttpClientFactory httpClientFactory,
        string clientName = "PulseBusWebhookClient")
    {
        _httpClientFactory = httpClientFactory ?? throw new ArgumentNullException(nameof(httpClientFactory));
        _clientName = string.IsNullOrWhiteSpace(clientName) ? "PulseBusWebhookClient" : clientName;
    }

    public async Task<MessageHandlingResult> DispatchAsync<T>(
        MessageEnvelope<T> envelope,
        Uri endpoint,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!endpoint.IsAbsoluteUri ||
            (endpoint.Scheme != Uri.UriSchemeHttp && endpoint.Scheme != Uri.UriSchemeHttps))
        {
            return MessageHandlingResult.DeadLetter($"Invalid webhook URI '{endpoint}'.");
        }

        try
        {
            var client = _httpClientFactory.CreateClient(_clientName);
            using var request = new HttpRequestMessage(HttpMethod.Post, endpoint)
            {
                Content = JsonContent.Create(envelope)
            };

            request.Headers.TryAddWithoutValidation("X-PulseBus-Message-Id", envelope.MessageId.ToString("D"));
            request.Headers.TryAddWithoutValidation("X-PulseBus-Category", envelope.Category);

            if (!string.IsNullOrWhiteSpace(envelope.CorrelationId))
            {
                request.Headers.TryAddWithoutValidation("X-PulseBus-Correlation-Id", envelope.CorrelationId);
            }

            if (!string.IsNullOrWhiteSpace(envelope.TenantId))
            {
                request.Headers.TryAddWithoutValidation("X-PulseBus-Tenant-Id", envelope.TenantId);
            }

            foreach (var header in envelope.Headers)
            {
                request.Headers.TryAddWithoutValidation(header.Key, header.Value);
            }

            using var response = await client.SendAsync(
                request,
                HttpCompletionOption.ResponseHeadersRead,
                cancellationToken);

            if (response.IsSuccessStatusCode)
            {
                return MessageHandlingResult.Success();
            }

            var statusCode = (int)response.StatusCode;

            // Treat rate limiting (429) and 5xx errors as transient so the broker can schedule a retry.
            if (statusCode == 429 || statusCode >= 500)
            {
                return MessageHandlingResult.Retry(
                    $"Webhook endpoint returned transient status {statusCode} ({response.ReasonPhrase}).");
            }

            // Client errors (400, 401, 403, 404, 422, etc.) will not succeed on blind retry.
            return MessageHandlingResult.DeadLetter(
                $"Webhook endpoint rejected payload with status {statusCode} ({response.ReasonPhrase}).");
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            // Distinguish HTTP client timeout from caller/host cancellation.
            return MessageHandlingResult.Retry("Webhook request timed out.");
        }
        catch (HttpRequestException ex)
        {
            return MessageHandlingResult.Retry($"Webhook HTTP transport error: {ex.Message}");
        }
    }
}