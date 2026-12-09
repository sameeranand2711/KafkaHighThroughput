using System.Threading.Channels;
using Confluent.Kafka;
using KafkaHighThroughput.Diagnostics;
using KafkaHighThroughput.Producer.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Producer.Internal;

internal sealed class AsyncDeliveryFailureDispatcher<TKey, TValue> : IAsyncDisposable
{
    private readonly Channel<ProducerDeliveryFailure<TKey, TValue>>? _channel;
    private readonly IProducerDeliveryFailureSink<TKey, TValue>? _sink;
    private readonly ILogger _logger;
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _pumpTask;

    public AsyncDeliveryFailureDispatcher(
        IProducerDeliveryFailureSink<TKey, TValue>? sink,
        ILogger logger)
    {
        _sink = sink;
        _logger = logger;

        if (sink is null)
        {
            _pumpTask = Task.CompletedTask;
            return;
        }

        _channel = Channel.CreateBounded<ProducerDeliveryFailure<TKey, TValue>>(
            new BoundedChannelOptions(1_024)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait,
            });
        _pumpTask = Task.Run(PumpAsync);
    }

    public void Report(DeliveryReport<TKey, TValue> report, Error? overrideError = null)
    {
        if (_channel is null)
            return;

        var failure = new ProducerDeliveryFailure<TKey, TValue>(
            report.Topic,
            report.Partition,
            report.Message.Key,
            report.Message.Value,
            overrideError ?? report.Error);

        if (!_channel.Writer.TryWrite(failure))
        {
            _logger.LogError(
                KafkaLogEvents.ProducerDeliveryFailed,
                "Producer delivery-failure sink queue is full; callback dropped for {Topic}/{Partition}",
                report.Topic,
                report.Partition.Value);
        }
    }

    public void ReportLocalFailure(string topic, TKey? key, TValue? value, Error error)
    {
        if (_channel is null)
            return;

        var failure = new ProducerDeliveryFailure<TKey, TValue>(
            topic,
            Partition.Any,
            key,
            value,
            error);

        if (!_channel.Writer.TryWrite(failure))
        {
            _logger.LogError(
                KafkaLogEvents.ProducerDeliveryFailed,
                "Producer delivery-failure sink queue is full; local failure notification dropped for {Topic}",
                topic);
        }
    }

    private async Task PumpAsync()
    {
        try
        {
            await foreach (var failure in _channel!.Reader.ReadAllAsync(_cts.Token))
            {
                try
                {
                    await _sink!.HandleAsync(failure, _cts.Token);
                }
                catch (OperationCanceledException) when (_cts.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception exception)
                {
                    _logger.LogError(
                        KafkaLogEvents.ProducerDeliveryFailed,
                        exception,
                        "Producer delivery-failure sink threw for {Topic}/{Partition}",
                        failure.Topic,
                        failure.Partition.Value);
                }
            }
        }
        catch (OperationCanceledException) when (_cts.IsCancellationRequested)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        _channel?.Writer.TryComplete();
        try
        {
            await _pumpTask.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (TimeoutException)
        {
            _cts.Cancel();
            _ = _pumpTask.ContinueWith(
                static (_, state) => ((CancellationTokenSource)state!).Dispose(),
                _cts,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            return;
        }
        _cts.Dispose();
    }
}
