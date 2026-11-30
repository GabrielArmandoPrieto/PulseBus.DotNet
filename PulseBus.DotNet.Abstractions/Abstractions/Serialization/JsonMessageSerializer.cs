using System.Text.Json;
using PulseBus.DotNet.Abstractions.Exceptions;

namespace PulseBus.DotNet.Abstractions.Serialization;

// Default JSON serializer backed by System.Text.Json for transport-agnostic payloads.
public sealed class JsonMessageSerializer : IMessageSerializer
{
    private readonly JsonSerializerOptions _options;

    #region [ Constructor ]
    public JsonMessageSerializer(JsonSerializerOptions? options = null)
    {
        _options = options ?? DefaultOptions;
    }
    #endregion

    #region [ DefaultOptions ]
    private static readonly JsonSerializerOptions DefaultOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };
    #endregion

    #region [ Serialize ]
    public byte[] Serialize<T>(T payload)
    {
        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(payload, _options);
        }
        catch (JsonException ex)
        {
            throw new PulseBusException($"Failed to serialize payload of type {typeof(T).Name}.", ex);
        }
    }
    #endregion

    #region [ Deserialize ]
    public T? Deserialize<T>(byte[] data)
    {
        if (data is null || data.Length == 0)
        {
            return default;
        }

        try
        {
            return JsonSerializer.Deserialize<T>(data, _options);
        }
        catch (JsonException ex)
        {
            throw new PulseBusException($"Failed to deserialize payload into {typeof(T).Name}.", ex);
        }
    } 
    #endregion
}