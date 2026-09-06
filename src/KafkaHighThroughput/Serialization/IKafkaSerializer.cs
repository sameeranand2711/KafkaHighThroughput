using System.Text.Json;

namespace KafkaHighThroughput.Serialization;

/// <summary>Application-level serializer abstraction used by Kafka producer registrations.</summary>
/// <remarks>
/// Implementations are shared by long-lived producer clients and may be called concurrently;
/// register them as thread-safe singletons.
/// </remarks>
public interface IKafkaSerializer<in T>
{
    /// <summary>Serializes one value to its Kafka wire representation.</summary>
    byte[] Serialize(T value);
}

/// <summary>
/// Nullable-aware application serializer for Kafka values where a null serialized
/// payload represents a compacted-topic tombstone. Implement this interface and
/// return <see langword="null"/> from <see cref="SerializeNullable"/> intentionally;
/// returning the bytes for JSON <c>null</c> is a non-null Kafka value instead.
/// </summary>
public interface IKafkaNullableSerializer<in T> : IKafkaSerializer<T>
{
    /// <summary>
    /// Serializes a value and returns <see langword="null"/> to emit a Kafka tombstone.
    /// </summary>
    byte[]? SerializeNullable(T value);

    byte[] IKafkaSerializer<T>.Serialize(T value) => SerializeNullable(value)!;
}

/// <summary>Application-level deserializer abstraction used by Kafka consumer registrations.</summary>
/// <remarks>
/// Implementations live for the lifetime of a consumer worker. They should be safe to reuse
/// across messages and should avoid retaining payload buffers.
/// </remarks>
public interface IKafkaDeserializer<out T>
{
    /// <summary>
    /// Deserializes one non-null Kafka wire payload. For compatibility, a Kafka null
    /// payload (tombstone) bypasses this method and maps to <c>default(T)</c>. Implement
    /// <see cref="IKafkaNullableDeserializer{T}"/> when null and empty payloads must be
    /// distinguished or when a tombstone needs explicit application handling.
    /// </summary>
    T Deserialize(ReadOnlySpan<byte> payload);
}

/// <summary>
/// Nullable-aware application deserializer for Kafka values where tombstones are meaningful.
/// The Kafka adapter passes both the payload and Confluent's explicit null flag, preserving the
/// distinction between a null payload and a non-null zero-length payload.
/// </summary>
public interface IKafkaNullableDeserializer<out T> : IKafkaDeserializer<T>
{
    /// <summary>Deserializes a payload while preserving Kafka's tombstone/null signal.</summary>
    T Deserialize(ReadOnlySpan<byte> payload, bool isNull);
}

/// <summary>
/// System.Text.Json implementation suitable for non-null JSON Kafka payloads. A JSON
/// null result throws <see cref="JsonException"/>.
/// </summary>
public sealed class SystemTextJsonKafkaSerializer<T> : IKafkaSerializer<T>, IKafkaDeserializer<T>
{
    private readonly JsonSerializerOptions? _options;

    /// <summary>Creates a codec using optional shared JSON settings.</summary>
    public SystemTextJsonKafkaSerializer(JsonSerializerOptions? options = null) => _options = options;

    /// <inheritdoc />
    public byte[] Serialize(T value) => JsonSerializer.SerializeToUtf8Bytes(value, _options);

    /// <inheritdoc />
    public T Deserialize(ReadOnlySpan<byte> payload) =>
        JsonSerializer.Deserialize<T>(payload, _options)
        ?? throw new JsonException($"Kafka JSON payload deserialized to null for {typeof(T).FullName}.");
}
