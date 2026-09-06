using KafkaHighThroughput.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.ProducerConsole;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        var count = ParseCount(args);
        var enqueueOnly = args.Any(static argument =>
            string.Equals(argument, "--enqueue", StringComparison.OrdinalIgnoreCase));

        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            Args = Array.Empty<string>(),
            ContentRootPath = AppContext.BaseDirectory,
        });
        builder.Logging.ClearProviders();
        builder.Logging.AddSimpleConsole(options => options.SingleLine = true);
        builder.Services
            .AddKafkaHighThroughput(builder.Configuration)
            .AddProducerClients()
            .AddProducerClient<ExampleProducerClient, string, string>();

        var host = builder.Build();

        try
        {
            await host.StartAsync();
            var producer = host.Services.GetRequiredService<ExampleProducerClient>();

            Console.WriteLine(
                "Publishing {0} record(s) using {1} mode.",
                count,
                enqueueOnly ? "enqueue" : "delivery-aware");

            for (var index = 0; index < count; index++)
            {
                var key = $"sample-{index}";
                var value = $"{{\"id\":{index},\"createdAtUtc\":\"{DateTimeOffset.UtcNow:O}\"}}";

                if (enqueueOnly)
                {
                    await producer.PublishAsync(key, value, CancellationToken.None);
                }
                else
                {
                    var result = await producer.PublishAndWaitAsync(key, value, CancellationToken.None);
                    Console.WriteLine(
                        "Delivered {0} to {1}[{2}]@{3}.",
                        key,
                        result.Topic,
                        result.Partition.Value,
                        result.Offset.Value);
                }
            }

            if (enqueueOnly)
                await WaitForEnqueuedDeliveriesAsync(producer, count);

            var metrics = await producer.GetMetricsAsync();
            Console.WriteLine(
                "Complete. produced={0}, delivered={1}, failed={2}",
                metrics.Produced,
                metrics.Delivered,
                metrics.Failed);

            return metrics.Failed == 0 && metrics.Delivered >= count ? 0 : 1;
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine(exception);
            return 1;
        }
        finally
        {
            await host.StopAsync(CancellationToken.None);
            if (host is IAsyncDisposable asyncDisposable)
                await asyncDisposable.DisposeAsync();
            else
                host.Dispose();
        }
    }

    private static int ParseCount(string[] args)
    {
        foreach (var argument in args)
        {
            if (int.TryParse(argument, out var count) && count > 0)
                return count;
        }

        return 10;
    }

    private static async Task WaitForEnqueuedDeliveriesAsync(
        ExampleProducerClient producer,
        int expectedCount)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        while (true)
        {
            timeout.Token.ThrowIfCancellationRequested();
            var metrics = await producer.GetMetricsAsync(timeout.Token);
            if (metrics.Delivered + metrics.Failed >= expectedCount)
                return;

            await Task.Delay(50, timeout.Token);
        }
    }
}
