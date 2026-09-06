using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Hosting.Internal;

namespace KafkaHighThroughput.Tests;

public sealed class OptionsTests
{
    [Fact]
    public void Consumer_options_map_all_pipeline_and_kafka_values()
    {
        var options = ValidConsumer();
        options.AutoOffsetReset = "Latest";
        options.ProcessingMode = "OrderedByPartition";
        options.PoisonMessageBehavior = "ContinueAfterDeadLetter";
        options.PartitionAssignmentStrategy = "RoundRobin";
        options.HandlerTimeoutMs = 250;
        options.MaxDegreeOfParallelism = 7;
        options.ShutdownMode = "Bounded";

        var mapped = KafkaConsumerOptionsMapper.ToSettings(options);

        Assert.Equal(AutoOffsetReset.Latest, mapped.Settings.ConsumerConfig.AutoOffsetReset);
        Assert.False(mapped.Settings.ConsumerConfig.EnableAutoCommit);
        Assert.Equal(BatchProcessingMode.OrderedByPartition, mapped.ProcessingMode);
        Assert.Equal(PoisonMessageBehavior.ContinueAfterDeadLetter, mapped.PoisonMessageBehavior);
        Assert.Equal(PartitionAssignmentStrategy.RoundRobin, mapped.Settings.ConsumerConfig.PartitionAssignmentStrategy);
        Assert.Equal(TimeSpan.FromMilliseconds(250), mapped.HandlerTimeout);
        Assert.Equal(7, mapped.Settings.MaxDegreeOfParallelism);
        Assert.Equal(ConsumerShutdownMode.Bounded, mapped.Settings.ShutdownMode);
    }

    [Theory]
    [InlineData("BatchMaxSize")]
    [InlineData("PollTimeoutMs")]
    [InlineData("RetryMaxAttempts")]
    [InlineData("SessionTimeoutMs")]
    public void Consumer_mapper_rejects_invalid_numeric_ranges(string property)
    {
        var options = ValidConsumer();
        typeof(KafkaConsumerWorkerOptions).GetProperty(property)!.SetValue(options, 0);

        Assert.Throws<InvalidOperationException>(() => KafkaConsumerOptionsMapper.ToSettings(options));
    }

    [Fact]
    public void Consumer_validator_rejects_case_insensitive_duplicate_names()
    {
        var first = ValidConsumer();
        var second = ValidConsumer();
        second.Name = first.Name.ToUpperInvariant();

        var result = new KafkaConsumerWorkersOptionsValidator().Validate(
            null, new KafkaConsumerWorkersOptions { Consumers = { first, second } });

        Assert.True(result.Failed);
        Assert.Contains(result.Failures!, failure => failure.Contains("duplicate consumer name", StringComparison.Ordinal));
    }

    [Fact]
    public void Consumer_options_default_to_graceful_shutdown()
    {
        var options = ValidConsumer();

        var mapped = KafkaConsumerOptionsMapper.ToSettings(options);

        Assert.Equal(ConsumerShutdownMode.Graceful, mapped.Settings.ShutdownMode);
    }

    [Fact]
    public void Consumer_mapper_rejects_invalid_shutdown_mode()
    {
        var options = ValidConsumer();
        options.ShutdownMode = "eventually";

        var error = Assert.Throws<InvalidOperationException>(() =>
            KafkaConsumerOptionsMapper.ToSettings(options));

        Assert.Contains("invalid ShutdownMode", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Producer_options_map_values()
    {
        var options = ValidProducer();
        options.CompressionType = "Zstd";
        options.Acks = "All";

        var mapped = KafkaProducerOptionsMapper.ToSettings(options);

        Assert.Equal(CompressionType.Zstd, mapped.ProducerConfig.CompressionType);
        Assert.Equal(Acks.All, mapped.ProducerConfig.Acks);
        Assert.Equal(options.ChannelCapacity, mapped.ChannelCapacity);
    }

    [Fact]
    public void Producer_options_default_to_all_acks_when_idempotence_is_enabled()
    {
        var mapped = KafkaProducerOptionsMapper.ToSettings(ValidProducer());

        Assert.True(mapped.ProducerConfig.EnableIdempotence);
        Assert.Equal(Acks.All, mapped.ProducerConfig.Acks);
    }

    [Fact]
    public void Producer_mapper_rejects_non_all_acks_when_idempotence_is_enabled()
    {
        var options = ValidProducer();
        options.Acks = "Leader";

        var error = Assert.Throws<InvalidOperationException>(() =>
            KafkaProducerOptionsMapper.ToSettings(options));

        Assert.Contains("EnableIdempotence requires Acks.All", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Producer_mapper_allows_leader_acks_when_idempotence_is_disabled()
    {
        var options = ValidProducer();
        options.EnableIdempotence = false;
        options.Acks = "Leader";

        var mapped = KafkaProducerOptionsMapper.ToSettings(options);

        Assert.False(mapped.ProducerConfig.EnableIdempotence);
        Assert.Equal(Acks.Leader, mapped.ProducerConfig.Acks);
    }

    [Theory]
    [InlineData("BatchSize")]
    [InlineData("ChannelCapacity")]
    [InlineData("QueueBufferingMaxMessages")]
    [InlineData("ShardCount")]
    public void Producer_mapper_rejects_invalid_numeric_ranges(string property)
    {
        var options = ValidProducer();
        typeof(KafkaProducerClientOptions).GetProperty(property)!.SetValue(options, 0);

        Assert.Throws<InvalidOperationException>(() => KafkaProducerOptionsMapper.ToSettings(options));
    }

    [Fact]
    public void Producer_validator_rejects_case_insensitive_duplicate_names()
    {
        var first = ValidProducer();
        var second = ValidProducer();
        second.Name = first.Name.ToUpperInvariant();

        var result = new KafkaProducerClientsOptionsValidator().Validate(
            null, new KafkaProducerClientsOptions { Producers = { first, second } });

        Assert.True(result.Failed);
        Assert.Contains(result.Failures!, failure => failure.Contains("duplicate producer name", StringComparison.Ordinal));
    }

    internal static KafkaConsumerWorkerOptions ValidConsumer() => new()
    {
        Name = "orders",
        BootstrapServers = "localhost:9092",
        GroupId = "orders-group",
        Topics = { "orders" },
    };

    internal static KafkaProducerClientOptions ValidProducer() => new()
    {
        Name = "orders",
        BootstrapServers = "localhost:9092",
    };
}
