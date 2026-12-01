using Microsoft.Extensions.DependencyInjection;
using PulseBus.DotNet.Abstractions.Webhooks;

namespace PulseBus.DotNet.Abstractions.Extensions;

public static class WebhookServiceCollectionExtensions
{
    public const string DefaultWebhookClientName = "PulseBusWebhookClient";

    #region [ AddPulseBusWebhookDispatcher ]
    /// <summary>
    /// Registers webhook dispatch services and configures a default HTTP client with a bounded timeout.
    /// </summary>
    public static IServiceCollection AddPulseBusWebhookDispatcher(
        this IServiceCollection services,
        TimeSpan? timeout = null,
        string clientName = DefaultWebhookClientName)
    {
        ArgumentNullException.ThrowIfNull(services);

        var resolvedClientName = string.IsNullOrWhiteSpace(clientName)
            ? DefaultWebhookClientName
            : clientName;

        var effectiveTimeout = timeout ?? TimeSpan.FromSeconds(15);

        services.AddHttpClient(resolvedClientName, client =>
        {
            client.Timeout = effectiveTimeout;
        });

        services.AddSingleton<IWebhookDispatcher>(sp =>
        {
            var factory = sp.GetRequiredService<IHttpClientFactory>();
            return new HttpWebhookDispatcher(factory, resolvedClientName);
        });

        return services;
    } 
    #endregion
}