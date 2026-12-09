using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Configuration;
using KafkaHighThroughput.Extensions;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;

namespace KafkaHighThroughput.Hosting.Internal;

/// <summary>
/// Validates and maps binding-friendly consumer options to runtime settings shared by
/// all configuration providers.
/// </summary>
internal static class KafkaConsumerOptionsMapper
{
    private static readonly HashSet<string> ReservedClientProperties = new(StringComparer.OrdinalIgnoreCase)
    {
        "bootstrap.servers", "group.id", "enable.auto.commit", "enable.auto.offset.store",
        "auto.offset.reset", "partition.assignment.strategy", "fetch.min.bytes",
        "fetch.wait.max.ms", "session.timeout.ms", "max.poll.interval.ms",
    };

    public static KafkaConsumerWorkerConfiguration ToSettings(KafkaConsumerWorkerOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.BootstrapServers))
            throw new InvalidOperationException($"Consumer '{options.Name}': BootstrapServers is required.");
        if (string.IsNullOrWhiteSpace(options.GroupId))
            throw new InvalidOperationException($"Consumer '{options.Name}': GroupId is required.");
        if (options.Topics.Count == 0)
            throw new InvalidOperationException($"Consumer '{options.Name}': at least one topic is required.");

        ValidateClientProperties(options.Name, options.ClientProperties);

        if (!Enum.TryParse<AutoOffsetReset>(options.AutoOffsetReset, ignoreCase: true, out var autoOffsetReset))
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': invalid AutoOffsetReset '{options.AutoOffsetReset}'.");

        if (!Enum.TryParse<PartitionAssignmentStrategy>(
                options.PartitionAssignmentStrategy,
                ignoreCase: true,
                out var partitionAssignmentStrategy))
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': invalid PartitionAssignmentStrategy '{options.PartitionAssignmentStrategy}'.");

        if (!Enum.TryParse<BatchProcessingMode>(options.ProcessingMode, ignoreCase: true, out var processingMode))
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': invalid ProcessingMode '{options.ProcessingMode}'. " +
                $"Must be '{nameof(BatchProcessingMode.Parallel)}' or '{nameof(BatchProcessingMode.OrderedByPartition)}'.");

        if (!Enum.TryParse<PoisonMessageBehavior>(options.PoisonMessageBehavior, ignoreCase: true, out var poisonMessageBehavior) ||
            !Enum.IsDefined(poisonMessageBehavior))
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': invalid PoisonMessageBehavior '{options.PoisonMessageBehavior}'.");

        if (!Enum.TryParse<ConsumerShutdownMode>(options.ShutdownMode, ignoreCase: true, out var shutdownMode))
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': invalid ShutdownMode '{options.ShutdownMode}'. " +
                $"Must be '{nameof(ConsumerShutdownMode.Graceful)}' or '{nameof(ConsumerShutdownMode.Bounded)}'.");

        // At least one attempt is required before terminal handling can run.
        if (options.RetryMaxAttempts < 1)
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': RetryMaxAttempts must be at least 1, was {options.RetryMaxAttempts}.");

        if (options.RetryInitialDelayMs < 0)
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': RetryInitialDelayMs must not be negative, was {options.RetryInitialDelayMs}.");

        if (options.BatchMaxSize < 1)
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': BatchMaxSize must be at least 1, was {options.BatchMaxSize}.");

        if (options.ChannelCapacity < options.BatchMaxSize)
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': ChannelCapacity ({options.ChannelCapacity}) should be at least " +
                $"BatchMaxSize ({options.BatchMaxSize}), or the accumulator will be starved between flushes.");

        if (options.FetchMinBytes < 1)
            throw new InvalidOperationException($"Consumer '{options.Name}': FetchMinBytes must be at least 1.");
        if (options.FetchWaitMaxMs < 0)
            throw new InvalidOperationException($"Consumer '{options.Name}': FetchWaitMaxMs must not be negative.");
        if (options.SessionTimeoutMs < 1)
            throw new InvalidOperationException($"Consumer '{options.Name}': SessionTimeoutMs must be at least 1.");
        if (options.MaxPollIntervalMs < 1)
            throw new InvalidOperationException($"Consumer '{options.Name}': MaxPollIntervalMs must be at least 1.");
        if (options.BatchMaxLingerMs < 0)
            throw new InvalidOperationException($"Consumer '{options.Name}': BatchMaxLingerMs must not be negative.");
        if (options.PollTimeoutMs < 1)
            throw new InvalidOperationException($"Consumer '{options.Name}': PollTimeoutMs must be at least 1.");
        if (options.ShutdownDrainTimeoutSeconds < 1)
            throw new InvalidOperationException($"Consumer '{options.Name}': ShutdownDrainTimeoutSeconds must be at least 1.");
        if (options.HandlerTimeoutMs < 0)
            throw new InvalidOperationException($"Consumer '{options.Name}': HandlerTimeoutMs must not be negative.");

        if (options.MaxDegreeOfParallelism < 0)
            throw new InvalidOperationException(
                $"Consumer '{options.Name}': MaxDegreeOfParallelism must not be negative, was {options.MaxDegreeOfParallelism}.");

        var settings = new KafkaConsumerSettings
        {
            ConsumerConfig = new ConsumerConfig(new Dictionary<string, string>(
                options.ClientProperties,
                StringComparer.OrdinalIgnoreCase))
            {
                BootstrapServers = options.BootstrapServers,
                GroupId = options.GroupId,
                EnableAutoCommit = false, // library-managed batch commits - never overridden here
                EnableAutoOffsetStore = false,
                AutoOffsetReset = autoOffsetReset,
                FetchMinBytes = options.FetchMinBytes,
                FetchWaitMaxMs = options.FetchWaitMaxMs,
                SessionTimeoutMs = options.SessionTimeoutMs,
                MaxPollIntervalMs = options.MaxPollIntervalMs,
                PartitionAssignmentStrategy = partitionAssignmentStrategy,
            },
            Topics = options.Topics,
            ChannelCapacity = options.ChannelCapacity,
            BatchMaxSize = options.BatchMaxSize,
            BatchMaxLinger = TimeSpan.FromMilliseconds(options.BatchMaxLingerMs),
            PollTimeout = TimeSpan.FromMilliseconds(options.PollTimeoutMs),
            MaxDegreeOfParallelism = options.MaxDegreeOfParallelism > 0
                ? options.MaxDegreeOfParallelism
                : Environment.ProcessorCount * 2,
            ShutdownDrainTimeout = TimeSpan.FromSeconds(options.ShutdownDrainTimeoutSeconds),
            ShutdownMode = shutdownMode,
        };

        return new KafkaConsumerWorkerConfiguration
        {
            Settings = settings,
            ProcessingMode = processingMode,
            RetryMaxAttempts = options.RetryMaxAttempts,
            RetryInitialDelay = TimeSpan.FromMilliseconds(options.RetryInitialDelayMs),
            PoisonMessageBehavior = poisonMessageBehavior,
            HandlerTimeout = options.HandlerTimeoutMs == 0
                ? null
                : TimeSpan.FromMilliseconds(options.HandlerTimeoutMs),
        };
    }

    private static void ValidateClientProperties(string name, Dictionary<string, string>? properties)
    {
        if (properties is null)
            throw new InvalidOperationException($"Consumer '{name}': ClientProperties must not be null.");

        var reserved = properties.Keys.FirstOrDefault(ReservedClientProperties.Contains);
        if (reserved is not null)
            throw new InvalidOperationException($"Consumer '{name}': ClientProperties cannot override library-owned property '{reserved}'.");
    }
}
