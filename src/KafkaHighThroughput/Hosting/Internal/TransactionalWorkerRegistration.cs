namespace KafkaHighThroughput.Hosting.Internal;

internal interface ITransactionalWorkerRegistration
{
    string TransactionalId { get; }
}

internal sealed class TransactionalWorkerRegistration<TConsumer> : ITransactionalWorkerRegistration
{
    public TransactionalWorkerRegistration(string transactionalId, TimeSpan transactionTimeout)
    {
        TransactionalId = transactionalId;
        TransactionTimeout = transactionTimeout;
    }

    public string TransactionalId { get; }
    public TimeSpan TransactionTimeout { get; }
}
