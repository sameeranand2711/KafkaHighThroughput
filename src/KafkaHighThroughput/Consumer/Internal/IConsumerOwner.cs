using Confluent.Kafka;

namespace KafkaHighThroughput.Consumer.Internal;

internal interface IConsumerOwner<TKey, TValue> : IAsyncDisposable
{
    Task RunAsync(
        CancellationToken cancellationToken,
        Task? processingCompleted = null,
        ShutdownDeadline? shutdownDeadline = null);

    void TryAcknowledge(OwnerCommand.Acknowledge command);
}
