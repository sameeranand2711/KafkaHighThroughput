using Confluent.Kafka;

namespace KafkaHighThroughput.Serialization.Internal;

internal sealed class KafkaSerializerAdapter<T> : ISerializer<T>
{
    private readonly IKafkaSerializer<T> _serializer;
    public KafkaSerializerAdapter(IKafkaSerializer<T> serializer) => _serializer = serializer;
    public byte[] Serialize(T data, SerializationContext context) => _serializer.Serialize(data);
}

internal sealed class KafkaDeserializerAdapter<T> : IDeserializer<T>
{
    private readonly IKafkaDeserializer<T> _deserializer;
    public KafkaDeserializerAdapter(IKafkaDeserializer<T> deserializer) => _deserializer = deserializer;
    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (_deserializer is IKafkaNullableDeserializer<T> nullableDeserializer)
            return nullableDeserializer.Deserialize(data, isNull);

        return isNull ? default! : _deserializer.Deserialize(data);
    }
}
