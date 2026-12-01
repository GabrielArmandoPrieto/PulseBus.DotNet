using Microsoft.Extensions.DependencyInjection;
using PulseBus.DotNet.Abstractions.Retries;
using PulseBus.DotNet.Redis.Retries;
using StackExchange.Redis;

namespace PulseBus.DotNet.Redis.Extensions;

public static class RedisRetryServiceCollectionExtensions
{
    #region [ AddPulseBusRedisRetryTracker ]
    /// <summary>
    /// Registers a Redis-backed retry attempt tracker so attempt counts survive consumer restarts.
    /// </summary>
    public static IServiceCollection AddPulseBusRedisRetryTracker(
        this IServiceCollection services,
        string keyPrefix = "pulsebus:retry")
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddSingleton<IRetryAttemptTracker>(sp =>
        {
            // Resolve IConnectionMultiplexer from DI and obtain the default Redis database.
            var multiplexer = sp.GetRequiredService<IConnectionMultiplexer>();
            var database = multiplexer.GetDatabase();
            return new RedisRetryAttemptTracker(database, keyPrefix);
        });

        return services;
    } 
    #endregion
}