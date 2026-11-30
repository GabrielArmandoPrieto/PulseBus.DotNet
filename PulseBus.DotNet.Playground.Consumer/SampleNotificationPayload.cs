namespace PulseBus.DotNet.Playground.Consumer;

// Matches the payload published by Playground.Producer for end-to-end verification.
public sealed record SampleNotificationPayload(
    string StudentCode,
    string Channel,
    string Message);