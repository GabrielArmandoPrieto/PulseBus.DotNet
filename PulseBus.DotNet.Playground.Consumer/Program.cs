using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Options;
using PulseBus.DotNet.Abstractions.Retries;
using PulseBus.DotNet.Playground.Common;
using PulseBus.DotNet.Playground.Consumer;
using PulseBus.DotNet.RabbitMQ.Consuming;
using PulseBus.DotNet.RabbitMQ.Options;
using PulseBus.DotNet.RabbitMQ.Publishing;
using PulseBus.DotNet.Redis.Retries;
using StackExchange.Redis;

// Toggle this flag to test with Redis retry tracking enabled vs. disabled (without Redis).
const bool useRedisRetryTracker = false;
const string redisConnectionString = "localhost:6379";

var configuration = new ConfigurationBuilder()
    .AddJsonFile("appsettings.json", optional: true, reloadOnChange: true)
    .Build();

IConnectionMultiplexer? redisConnection = null;
IRetryAttemptTracker? retryAttemptTracker = null;

if (useRedisRetryTracker)
{
    // Connect to local Redis only when retry attempt persistence across consumer restarts is enabled.
    redisConnection = await ConnectionMultiplexer.ConnectAsync(redisConnectionString);
    retryAttemptTracker = new RedisRetryAttemptTracker(redisConnection.GetDatabase());
}

OnDeadLetterAsync<SampleNotificationPayload> onDeadLetter = async (context, ct) =>
{
    Console.WriteLine(
        $"[Consumer DeadLetter] MessageId={context.Envelope.MessageId} | Tenant={context.Envelope.TenantId} | Origin={context.Origin} | Attempt={context.AttemptCount} | Reason={context.Reason ?? "none"}");

    // Persist dead-letter state, write audit record, or trigger alert on the consumer side.
    await Task.CompletedTask;
};

var services = new ServiceCollection();
services.AddOptions<RabbitMqDeadLetterOptions<SampleNotificationPayload>>()
    .Configure(options =>
    {
        options.OnDeadLetter = onDeadLetter;
    });

await using var serviceProvider = services.BuildServiceProvider();

var retryPolicy = Options.Create(new RetryPolicy() { MaxAttempts = 1 });

await using var connectionProvider = PlaygroundCommon.GetRabittProvider(configuration);
await using var consumer = new RabbitMqMessageConsumer(
    connectionProvider: connectionProvider,
    retryPolicy: retryPolicy,
    retryAttemptTracker: retryAttemptTracker,
    serviceProvider: serviceProvider);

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
    $"Consumer listening on category 'notifications.test' (Section={RabbitMqOptions.SectionName}, RedisRetryTracker: {(useRedisRetryTracker ? "ON" : "OFF")}). Press ENTER or Ctrl+C to stop...");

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