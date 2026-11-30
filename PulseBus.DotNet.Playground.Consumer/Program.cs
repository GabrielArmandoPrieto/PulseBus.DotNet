using PulseBus.DotNet.Playground.Common;
using PulseBus.DotNet.Playground.Consumer;
using PulseBus.DotNet.RabbitMQ.Consuming;

await using var connectionProvider = PlaygroundCommon.GetRabittProvider();
await using var consumer = new RabbitMqMessageConsumer(connectionProvider);

var handler = new SampleNotificationHandler();
await consumer.SubscribeAsync("notifications.test", handler);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, eventArgs) =>
{
    eventArgs.Cancel = true;
    cts.Cancel();
};

await consumer.StartAsync(cts.Token);
Console.WriteLine("Consumer listening on category 'notifications.test'. Press ENTER or Ctrl+C to stop...");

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