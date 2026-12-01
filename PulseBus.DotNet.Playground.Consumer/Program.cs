using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Options;
using PulseBus.DotNet.Abstractions.Retries;
using PulseBus.DotNet.Playground.Common;
using PulseBus.DotNet.Playground.Consumer;
using PulseBus.DotNet.RabbitMQ.Consuming;
using PulseBus.DotNet.Redis.Retries;
using StackExchange.Redis;

// Toggle this flag to test with Redis retry tracking enabled vs. disabled (without Redis).
const bool useRedisRetryTracker = false;
const string redisConnectionString = "localhost:6379";

IConnectionMultiplexer? redisConnection = null;
IRetryAttemptTracker? retryAttemptTracker = null;

if (useRedisRetryTracker)
{
    // Connect to local Redis only when retry attempt persistence across consumer restarts is enabled.
    redisConnection = await ConnectionMultiplexer.ConnectAsync(redisConnectionString);
    retryAttemptTracker = new RedisRetryAttemptTracker(redisConnection.GetDatabase());
}

var retryPolicy = Options.Create(new RetryPolicy() { MaxAttempts = 5 });

await using var connectionProvider = PlaygroundCommon.GetRabittProvider();
await using var consumer = new RabbitMqMessageConsumer(
    connectionProvider: connectionProvider,
    retryPolicy: retryPolicy,
    retryAttemptTracker: retryAttemptTracker);

var handler = new SampleNotificationHandler();
await consumer.SubscribeAsync("notifications.test", handler);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cts.Cancel();
};

await consumer.StartAsync(cts.Token);
Console.WriteLine(
    $"Consumer listening on category 'notifications.test' (RedisRetryTracker: {(useRedisRetryTracker ? "ON" : "OFF")}). Press ENTER or Ctrl+C to stop...");

// Wait for ENTER on a background task while still honoring Ctrl+C via cts.Token.
var enterTask = Task.Run(() =>
{
    Console.ReadLine();
    if (!cts.IsCancellationRequested)
    {
        cts.Cancel();
    }
});

try
{
    await Task.Delay(Timeout.Infinite, cts.Token);
}
catch (OperationCanceledException)
{
    // Expected path when stopping via ENTER or Ctrl+C.
}
finally
{
    cts.Cancel();
}

await Task.WhenAny(enterTask, Task.Delay(TimeSpan.FromMilliseconds(200)));

if (redisConnection is not null)
{
    await redisConnection.DisposeAsync();
}