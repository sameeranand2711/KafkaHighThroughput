using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;
using KafkaHighThroughput.Hosting.Configuration;
using KafkaHighThroughput.Hosting.Extensions;
using KafkaHighThroughput.Hosting.Internal;
using KafkaHighThroughput.Producer.Configuration;
using Microsoft.Extensions.DependencyInjection;
using KafkaHighThroughput.Hosting.Health;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaHighThroughput.Tests;

public sealed class HostingTests
{
    [Fact]
    public async Task Consumer_workers_default_to_stopping_the_host_on_unhandled_failure()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddKafkaConsumerWorkers(new ConfigurationBuilder().Build());
        await using var provider = services.BuildServiceProvider();

        Assert.Equal(
            KafkaWorkerExceptionBehavior.StopHost,
            provider.GetRequiredService<KafkaWorkerFailureOptions>().Behavior);
    }

    [Fact]
    public void Continue_after_dead_letter_requires_an_explicit_handler()
    {
        var options = OptionsTests.ValidConsumer();
        options.PoisonMessageBehavior = "ContinueAfterDeadLetter";
        var configuration = KafkaConsumerOptionsMapper.ToSettings(options);
        var factory = new KafkaConsumerWorkerFactory(
            NullLoggerFactory.Instance,
            Array.Empty<IConsumerLagRegistrationSink>());

        var error = Assert.Throws<InvalidOperationException>(() =>
            factory.Create<string, string>(configuration, "orders"));

        Assert.Contains("no IDeadLetterHandler", error.Message);
    }

    [Fact]
    public async Task LogOnly_completes_failed_worker_without_propagating_to_host()
    {
        await using var provider = CreateWorkerProvider(KafkaWorkerExceptionBehavior.LogOnly);
        var worker = ActivatorUtilities.CreateInstance<
            KafkaConsumerHostedService<TestTopicConsumer, string, string>>(provider);

        await worker.StartAsync(CancellationToken.None);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.True(worker.ExecuteTask.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task StopHost_preserves_worker_failure_propagation()
    {
        await using var provider = CreateWorkerProvider(KafkaWorkerExceptionBehavior.StopHost);
        var worker = ActivatorUtilities.CreateInstance<
            KafkaConsumerHostedService<TestTopicConsumer, string, string>>(provider);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            async () =>
            {
                await worker.StartAsync(CancellationToken.None);
                await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(2));
            });
        Assert.Equal("configuration failed", error.Message);
    }

    [Fact]
    public async Task Producer_database_provider_async_disposes_each_lookup_scope()
    {
        TrackingProducerRepository.Reset();
        var services = new ServiceCollection();
        services.AddScoped<IKafkaProducerConfigRepository, TrackingProducerRepository>();
        await using var provider = services.BuildServiceProvider(validateScopes: true);
        var subject = new DatabaseKafkaProducerConfigProvider(
            provider.GetRequiredService<IServiceScopeFactory>());

        KafkaProducerSettings first = await subject.GetSettingsAsync("orders", CancellationToken.None);
        KafkaProducerSettings second = await subject.GetSettingsAsync("orders", CancellationToken.None);

        Assert.Equal("localhost:9092", first.ProducerConfig.BootstrapServers);
        Assert.Equal("localhost:9092", second.ProducerConfig.BootstrapServers);
        Assert.Equal(2, TrackingProducerRepository.Created);
        Assert.Equal(2, TrackingProducerRepository.Disposed);
    }

    [Fact]
    public void Internal_namespaces_do_not_expose_implementation_types()
    {
        var accidentalPublicTypes = typeof(KafkaConsumerWorkerOptions).Assembly.ExportedTypes
            .Where(type => type.Namespace?.EndsWith(".Internal", StringComparison.Ordinal) == true)
            .ToArray();

        Assert.Empty(accidentalPublicTypes);
    }

    private static ServiceProvider CreateWorkerProvider(KafkaWorkerExceptionBehavior behavior)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddScoped<TestTopicConsumer>();
        services.AddScoped<IKafkaConsumerConfigProvider, ThrowingConsumerConfigProvider>();
        services.AddSingleton(new KafkaWorkerFailureOptions(behavior));
        services.AddSingleton<KafkaHealthRegistry>();
        return services.BuildServiceProvider(validateScopes: true);
    }

    private sealed class TestTopicConsumer : IKafkaTopicConsumer<string, string>
    {
        public string ConsumerName => "test";
        public Task HandleAsync(ConsumeResult<string, string> message, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class ThrowingConsumerConfigProvider : IKafkaConsumerConfigProvider
    {
        public async Task<KafkaConsumerWorkerConfiguration> GetSettingsAsync(
            string consumerName,
            CancellationToken cancellationToken)
        {
            await Task.Yield();
            throw new InvalidOperationException("configuration failed");
        }
    }

    private sealed class TrackingProducerRepository : IKafkaProducerConfigRepository, IAsyncDisposable
    {
        private static int _created;
        private static int _disposed;

        public TrackingProducerRepository() => Interlocked.Increment(ref _created);

        public static int Created => Volatile.Read(ref _created);
        public static int Disposed => Volatile.Read(ref _disposed);
        public static void Reset()
        {
            Volatile.Write(ref _created, 0);
            Volatile.Write(ref _disposed, 0);
        }

        public Task<KafkaProducerClientOptions?> GetByNameAsync(
            string producerName,
            CancellationToken cancellationToken) =>
            Task.FromResult<KafkaProducerClientOptions?>(new KafkaProducerClientOptions
            {
                Name = producerName,
                BootstrapServers = "localhost:9092",
            });

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposed);
            return ValueTask.CompletedTask;
        }
    }
}
