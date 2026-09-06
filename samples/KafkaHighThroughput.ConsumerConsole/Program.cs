using KafkaHighThroughput.Hosting;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.ConsumerConsole;

internal static class Program
{
    public static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            Args = args,
            ContentRootPath = AppContext.BaseDirectory,
        });
        builder.Logging.ClearProviders();
        builder.Logging.AddSimpleConsole(options => options.SingleLine = true);
        builder.Services
            .AddKafkaHighThroughput(builder.Configuration)
            .AddConsumerWorkers()
            .AddConsumerLagMonitoring()
            .AddTopicConsumer<ExampleTopicConsumer, string, string>();

        var host = builder.Build();
        Console.WriteLine("Consuming high-volume-topic. Press Ctrl+C to stop.");
        await host.RunAsync();
    }
}
