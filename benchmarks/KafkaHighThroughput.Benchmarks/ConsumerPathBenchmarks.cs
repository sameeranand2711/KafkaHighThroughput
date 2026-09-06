using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using KafkaHighThroughput.Consumer.Abstractions;
using KafkaHighThroughput.Consumer.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaHighThroughput.Benchmarks;

[MemoryDiagnoser]
public class ConsumerPathBenchmarks
{
    private readonly IReadOnlyList<ConsumeResult<string, string>> _batch;
    private readonly ParallelBatchProcessor<string, string> _parallel;
    private readonly OrderedByPartitionBatchProcessor<string, string> _ordered;
    private readonly SizeOrLingerBatchAccumulator<string, string> _accumulator;
    private readonly ServiceProvider _serviceProvider;

    public ConsumerPathBenchmarks()
    {
        _batch = Enumerable.Range(0, 100)
            .Select(index => new ConsumeResult<string, string>
            {
                Topic = "benchmark",
                Partition = new Partition(index % 8),
                Offset = new Offset(index / 8),
                Message = new Message<string, string> { Key = index.ToString(), Value = "value" },
            })
            .ToArray();
        var retry = new PassThroughRetryPolicy();
        _parallel = new ParallelBatchProcessor<string, string>(8, retry);
        _ordered = new OrderedByPartitionBatchProcessor<string, string>(8, retry);
        _accumulator = new SizeOrLingerBatchAccumulator<string, string>(100, TimeSpan.Zero);
        _serviceProvider = new ServiceCollection().AddScoped<ScopedMarker>().BuildServiceProvider();
    }

    [Benchmark]
    public Task ParallelConsumerProcessor() =>
        _parallel.ProcessAsync(_batch, HandleAsync, static _ => { }, CancellationToken.None);

    [Benchmark]
    public Task OrderedByPartitionProcessor() =>
        _ordered.ProcessAsync(_batch, HandleAsync, static _ => { }, CancellationToken.None);

    [Benchmark]
    public IReadOnlyList<ConsumeResult<string, string>> AccumulatorDrain()
    {
        foreach (var message in _batch)
            _accumulator.Add(message);
        return _accumulator.Drain();
    }

    [Benchmark]
    public object PerMessageDiScopeOverhead()
    {
        using var scope = _serviceProvider.CreateScope();
        return scope.ServiceProvider.GetRequiredService<ScopedMarker>();
    }

    private static Task HandleAsync(ConsumeResult<string, string> message, CancellationToken cancellationToken) =>
        Task.CompletedTask;

    private sealed class PassThroughRetryPolicy : IRetryPolicy<string, string>
    {
        public Task ExecuteAsync(
            ConsumeResult<string, string> message,
            Func<ConsumeResult<string, string>, CancellationToken, Task> handler,
            CancellationToken cancellationToken) => handler(message, cancellationToken);
    }

    private sealed class ScopedMarker;
}
