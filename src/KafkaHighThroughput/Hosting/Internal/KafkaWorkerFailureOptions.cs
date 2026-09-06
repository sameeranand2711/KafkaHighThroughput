using KafkaHighThroughput.Hosting.Extensions;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed class KafkaWorkerFailureOptions
{
    public KafkaWorkerFailureOptions(KafkaWorkerExceptionBehavior behavior) => Behavior = behavior;

    public KafkaWorkerExceptionBehavior Behavior { get; }
}
