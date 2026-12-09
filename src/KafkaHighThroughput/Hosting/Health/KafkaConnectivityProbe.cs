using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaHighThroughput.Hosting.Internal;

namespace KafkaHighThroughput.Hosting.Health;

/// <summary>Owns and rate-limits an admin-client connectivity probe.</summary>
internal sealed class KafkaConnectivityProbe : IDisposable
{
    private readonly IAdminClient _adminClient;
    private readonly TopicCollection? _requiredTopics;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly object _cacheSync = new();
    private DateTimeOffset _lastCheckUtc;
    private Exception? _lastFailure;

    public KafkaConnectivityProbe(ClientConfig clientConfig, IEnumerable<string>? requiredTopics = null)
    {
        var adminConfig = KafkaConsumerLagClientFactory.CreateAdminConfig(clientConfig);
        _adminClient = new AdminClientBuilder(adminConfig).Build();
        var topics = requiredTopics?.Distinct(StringComparer.Ordinal).ToArray();
        _requiredTopics = topics is { Length: > 0 }
            ? TopicCollection.OfTopicNames(topics)
            : null;
    }

    public async Task<Exception?> CheckAsync(
        TimeSpan requestTimeout,
        TimeSpan cacheDuration,
        CancellationToken cancellationToken)
    {
        lock (_cacheSync)
        {
            if (DateTimeOffset.UtcNow - _lastCheckUtc < cacheDuration)
                return _lastFailure;
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (_cacheSync)
            {
                if (DateTimeOffset.UtcNow - _lastCheckUtc < cacheDuration)
                    return _lastFailure;
            }

            Exception? failure = null;
            try
            {
                await _adminClient.DescribeClusterAsync(
                        new DescribeClusterOptions { RequestTimeout = requestTimeout })
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (_requiredTopics is not null)
                {
                    await _adminClient.DescribeTopicsAsync(
                            _requiredTopics,
                            new DescribeTopicsOptions { RequestTimeout = requestTimeout })
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                failure = exception;
            }

            lock (_cacheSync)
            {
                _lastFailure = failure;
                _lastCheckUtc = DateTimeOffset.UtcNow;
            }

            return failure;
        }
        finally
        {
            _gate.Release();
        }
    }

    public void Dispose()
    {
        _adminClient.Dispose();
        _gate.Dispose();
    }
}
