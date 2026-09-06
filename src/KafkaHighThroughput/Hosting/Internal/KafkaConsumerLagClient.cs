using Confluent.Kafka;
using Confluent.Kafka.Admin;
using System.Reflection;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed class KafkaConsumerLagClientFactory : IConsumerLagClientFactory
{
    public IConsumerLagClient Create(ConsumerConfig consumerConfig)
    {
        var config = CreateAdminConfig(consumerConfig);
        return new KafkaConsumerLagClient(new AdminClientBuilder(config).Build());
    }

    internal static AdminClientConfig CreateAdminConfig(ConsumerConfig consumerConfig)
    {
        // ConsumerConfig contains group, fetch, assignment, and polling properties
        // that are invalid for an admin client. Copy only ClientConfig's shared
        // connection properties so TLS/SASL and network configuration are retained
        // without producing native configuration warnings.
        var adminConfig = new AdminClientConfig();
        foreach (var property in typeof(ClientConfig).GetProperties(BindingFlags.Instance | BindingFlags.Public))
        {
            if (!property.CanRead || !property.CanWrite || property.GetIndexParameters().Length != 0)
                continue;

            var value = property.GetValue(consumerConfig);
            if (value is not null)
                property.SetValue(adminConfig, value);
        }

        return adminConfig;
    }
}

internal sealed class KafkaConsumerLagClient : IConsumerLagClient
{
    private readonly IAdminClient _adminClient;

    public KafkaConsumerLagClient(IAdminClient adminClient) => _adminClient = adminClient;

    public async Task<IReadOnlyDictionary<TopicPartition, Offset>> GetLatestOffsetsAsync(
        IReadOnlyList<TopicPartition> partitions,
        TimeSpan requestTimeout)
    {
        var requestedOffsets = partitions.Select(static partition =>
            new TopicPartitionOffsetSpec
            {
                TopicPartition = partition,
                OffsetSpec = OffsetSpec.Latest(),
            });
        var result = await _adminClient.ListOffsetsAsync(
            requestedOffsets,
            new ListOffsetsOptions { RequestTimeout = requestTimeout });

        var offsets = new Dictionary<TopicPartition, Offset>();
        foreach (var info in result.ResultInfos)
        {
            var value = info.TopicPartitionOffsetError;
            if (value.Error.IsError)
                throw new KafkaException(value.Error);
            offsets[value.TopicPartition] = value.Offset;
        }

        return offsets;
    }

    public async Task<IReadOnlyDictionary<TopicPartition, Offset>> GetCommittedOffsetsAsync(
        string groupId,
        IReadOnlyList<TopicPartition> partitions,
        TimeSpan requestTimeout)
    {
        var result = await _adminClient.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, partitions.ToList())],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = requestTimeout });

        var offsets = new Dictionary<TopicPartition, Offset>();
        foreach (var partition in result.SelectMany(static group => group.Partitions))
        {
            if (partition.Error.IsError)
                throw new KafkaException(partition.Error);
            offsets[partition.TopicPartition] = partition.Offset;
        }

        return offsets;
    }

    public void Dispose() => _adminClient.Dispose();
}
