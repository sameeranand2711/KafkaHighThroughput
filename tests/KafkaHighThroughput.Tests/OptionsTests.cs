using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Hosting.Internal;
using KafkaHighThroughput.Producer.Configuration;

namespace KafkaHighThroughput.Tests;

public sealed class OptionsTests
{
    [Theory]
    [InlineData("999")]
    [InlineData("-1")]
    public void Undefined_poison_behavior_cannot_enable_implicit_discard(string value)
    {
        var options = ValidConsumer();
        options.PoisonMessageBehavior = value;
        Assert.Throws<InvalidOperationException>(() => KafkaConsumerOptionsMapper.ToSettings(options));
    }

    [Fact]
    public void Default_queue_sizes_bound_large_payload_retention()
    {
        var consumerOptions = new KafkaConsumerWorkerOptions();
        var producerOptions = new KafkaProducerClientOptions();
        var consumerSettings = new KafkaConsumerSettings
        {
            ConsumerConfig = new ConsumerConfig(),
            Topics = Array.Empty<string>(),
        };
        var producerSettings = new KafkaProducerSettings
        {
            ProducerConfig = new ProducerConfig(),
        };

        Assert.Equal(512, consumerOptions.ChannelCapacity);
        Assert.Equal(100, consumerOptions.BatchMaxSize);
        Assert.Equal(256, producerOptions.ChannelCapacity);
        Assert.Equal(512, consumerSettings.ChannelCapacity);
        Assert.Equal(100, consumerSettings.BatchMaxSize);
        Assert.Equal(64, consumerSettings.DeferredBufferCapacity);
        Assert.Equal(256, producerSettings.ChannelCapacity);
    }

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
        Assert.False(mapped.Settings.ConsumerConfig.EnableAutoOffsetStore);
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

    [Fact]
    public void Consumer_mapper_preserves_security_properties_and_rejects_owned_overrides()
    {
        var options = ValidConsumer();
        options.ClientProperties["security.protocol"] = "SaslSsl";
        options.ClientProperties["sasl.mechanism"] = "PLAIN";
        options.ClientProperties["sasl.username"] = "service-account";

        var mapped = KafkaConsumerOptionsMapper.ToSettings(options);

        Assert.Equal(SecurityProtocol.SaslSsl, mapped.Settings.ConsumerConfig.SecurityProtocol);
        Assert.Equal(SaslMechanism.Plain, mapped.Settings.ConsumerConfig.SaslMechanism);
        Assert.Equal("service-account", mapped.Settings.ConsumerConfig.SaslUsername);

        options.ClientProperties["enable.auto.commit"] = "true";
        Assert.Throws<InvalidOperationException>(() => KafkaConsumerOptionsMapper.ToSettings(options));
    }

    [Fact]
    public void Producer_mapper_preserves_security_properties_and_rejects_owned_overrides()
    {
        var options = ValidProducer();
        options.ClientProperties["security.protocol"] = "SaslSsl";
        options.ClientProperties["sasl.mechanism"] = "SCRAM-SHA-256";

        var mapped = KafkaProducerOptionsMapper.ToSettings(options);

        Assert.Equal(SecurityProtocol.SaslSsl, mapped.ProducerConfig.SecurityProtocol);
        Assert.Equal(SaslMechanism.ScramSha256, mapped.ProducerConfig.SaslMechanism);

        options.ClientProperties["enable.idempotence"] = "false";
        Assert.Throws<InvalidOperationException>(() => KafkaProducerOptionsMapper.ToSettings(options));
    }

    [Fact]
    public void Mapping_does_not_mutate_bound_native_property_dictionaries()
    {
        var consumer = ValidConsumer();
        consumer.ClientProperties["security.protocol"] = "Ssl";
        var producer = ValidProducer();
        producer.ClientProperties["security.protocol"] = "Ssl";

        _ = KafkaConsumerOptionsMapper.ToSettings(consumer);
        _ = KafkaConsumerOptionsMapper.ToSettings(consumer);
        _ = KafkaProducerOptionsMapper.ToSettings(producer);
        _ = KafkaProducerOptionsMapper.ToSettings(producer);

        Assert.Equal(new[] { "security.protocol" }, consumer.ClientProperties.Keys);
        Assert.Equal(new[] { "security.protocol" }, producer.ClientProperties.Keys);
    }

    [Fact]
    public void Producer_mapper_rejects_unsafe_sharding()
    {
        var options = ValidProducer();
        options.EnableSharding = true;

        var error = Assert.Throws<InvalidOperationException>(() =>
            KafkaProducerOptionsMapper.ToSettings(options));

        Assert.Contains("cannot preserve Kafka partition ordering", error.Message);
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
