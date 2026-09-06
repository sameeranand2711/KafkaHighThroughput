using Confluent.Kafka;
using KafkaHighThroughput.Hosting.Abstractions;

namespace WebApiSample.Consumers;

/// <summary>
/// Handles messages from the "payments" topic (primary cluster). Independent from
/// <see cref="OrdersConsumer"/> - its own message contract, its own dependencies, its
/// own configuration entry - even though both run as background workers in the same
/// process and on the same cluster. This is the point of splitting consumers into
/// classes: each topic's concerns stay isolated instead of living in shared
/// Program.cs closures.
/// </summary>
public sealed class PaymentsConsumer : IKafkaTopicConsumer<string, string>
{
    private readonly IPaymentProcessor _paymentProcessor;
    private readonly ILogger<PaymentsConsumer> _logger;

    public PaymentsConsumer(IPaymentProcessor paymentProcessor, ILogger<PaymentsConsumer> logger)
    {
        _paymentProcessor = paymentProcessor;
        _logger = logger;
    }

    /// <summary>Must match the "Name" field of this consumer's entry under "KafkaConsumerWorkers" in appsettings.json.</summary>
    public string ConsumerName => "payments-consumer";

    public async Task HandleAsync(ConsumeResult<string, string> message, CancellationToken cancellationToken)
    {
        var payment = PaymentMessage.Deserialize(message.Message.Value);

        _logger.LogInformation("Processing payment {PaymentId} for order {OrderId}", payment.PaymentId, payment.OrderId);

        await _paymentProcessor.ProcessAsync(payment, cancellationToken);
    }
}

public sealed record PaymentMessage(string PaymentId, string OrderId, decimal Amount)
{
    public static PaymentMessage Deserialize(string json) =>
        System.Text.Json.JsonSerializer.Deserialize<PaymentMessage>(json)
        ?? throw new InvalidOperationException("Payment message payload was null.");
}

public interface IPaymentProcessor
{
    Task ProcessAsync(PaymentMessage payment, CancellationToken cancellationToken);
}

public sealed class PaymentProcessor : IPaymentProcessor
{
    public Task ProcessAsync(PaymentMessage payment, CancellationToken cancellationToken) => Task.CompletedTask;
}
