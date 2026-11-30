namespace PulseBus.DotNet.Playground.Producer;

// Sample domain payload to verify end-to-end publishing through RabbitMQ.
public sealed record SampleNotificationPayload(
    string StudentCode,
    string Channel,
    string Message);