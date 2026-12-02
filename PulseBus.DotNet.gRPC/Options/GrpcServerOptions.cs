
using PulseBus.DotNet.Abstractions.Channels;

namespace PulseBus.DotNet.Grpc.Options;

public sealed class GrpcServerOptions
{
    public const string SectionName = "PulseBus:Grpc:Server";

    #region [ Properties ]
    /// <summary>
    /// Shared channel type defined in PulseBus.DotNet.Abstractions (e.g., Tcp or Webhook).
    /// </summary>
    public ChannelType ChannelType { get; set; } = ChannelType.Tcp;

    /// <summary>
    /// Optional route path when hosting a Webhook endpoint.
    /// </summary>
    public string? WebhookPath { get; set; }

    /// <summary>
    /// Optional expected signature/secret to validate incoming Webhook calls.
    /// </summary>
    public string? ExpectedWebhookSignature { get; set; }

    /// <summary>
    /// Maximum size in bytes for incoming gRPC requests. Null uses the server default.
    /// </summary>
    public int? MaxReceiveMessageSizeBytes { get; set; }

    /// <summary>
    /// Maximum size in bytes for outgoing gRPC responses. Null uses the server default.
    /// </summary>
    public int? MaxSendMessageSizeBytes { get; set; }

    /// <summary>
    /// Includes detailed exception messages in RpcException responses (enable only in development).
    /// </summary>
    public bool EnableDetailedErrors { get; set; }

    /// <summary>
    /// Enables gRPC server reflection when hosted in ASP.NET Core.
    /// </summary>
    public bool EnableReflection { get; set; }

    /// <summary>
    /// Routes unknown categories or payload deserialization errors to DeadLetter outcome
    /// instead of failing the RPC call with an error status when true.
    /// </summary>
    public bool RouteInvalidEnvelopesToDeadLetter { get; set; } 
    #endregion
}