using Microsoft.Extensions.Logging;

namespace KafkaHighThroughput.Diagnostics;

internal static class KafkaLogEvents
{
    public static readonly EventId ProducerStarting = new(1000, nameof(ProducerStarting));
    public static readonly EventId ProducerStarted = new(1001, nameof(ProducerStarted));
    public static readonly EventId ProducerDeliveryFailed = new(1002, nameof(ProducerDeliveryFailed));
    public static readonly EventId ProducerFatal = new(1003, nameof(ProducerFatal));
    public static readonly EventId ProducerStopping = new(1004, nameof(ProducerStopping));
    public static readonly EventId ConsumerStarting = new(2000, nameof(ConsumerStarting));
    public static readonly EventId ConsumerStopped = new(2001, nameof(ConsumerStopped));
    public static readonly EventId ConsumerFatal = new(2002, nameof(ConsumerFatal));
    public static readonly EventId PartitionsAssigned = new(2003, nameof(PartitionsAssigned));
    public static readonly EventId PartitionsRevoked = new(2004, nameof(PartitionsRevoked));
    public static readonly EventId CommitSucceeded = new(2005, nameof(CommitSucceeded));
    public static readonly EventId CommitFailed = new(2006, nameof(CommitFailed));
    public static readonly EventId HandlerRetry = new(2007, nameof(HandlerRetry));
    public static readonly EventId DeadLetter = new(2008, nameof(DeadLetter));
    public static readonly EventId RebalanceCompleted = new(2009, nameof(RebalanceCompleted));
}
