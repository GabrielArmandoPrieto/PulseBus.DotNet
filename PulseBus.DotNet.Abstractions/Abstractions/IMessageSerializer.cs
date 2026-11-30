namespace PulseBus.DotNet.Abstractions.Serialization;

public interface IMessageSerializer
{
    byte[] Serialize<T>(T payload);

    T? Deserialize<T>(byte[] data);
}