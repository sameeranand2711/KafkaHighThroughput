using KafkaHighThroughput.Hosting.Configuration;
using Microsoft.Extensions.Options;

namespace KafkaHighThroughput.Hosting.Internal;

internal sealed class KafkaConsumerWorkersOptionsValidator : IValidateOptions<KafkaConsumerWorkersOptions>
{
    public ValidateOptionsResult Validate(string? name, KafkaConsumerWorkersOptions options)
    {
        var failures = new List<string>();
        var consumers = options.Consumers;

        if (consumers is null)
            return ValidateOptionsResult.Fail("KafkaConsumerWorkers: Consumers must not be null.");

        AddDuplicateNameFailures(consumers.Select(c => c?.Name), "consumer", failures);

        for (var index = 0; index < consumers.Count; index++)
        {
            var consumer = consumers[index];
            if (consumer is null)
            {
                failures.Add($"KafkaConsumerWorkers: Consumers[{index}] must not be null.");
                continue;
            }

            if (string.IsNullOrWhiteSpace(consumer.Name))
                failures.Add($"KafkaConsumerWorkers: Consumers[{index}].Name is required.");

            try
            {
                KafkaConsumerOptionsMapper.ToSettings(consumer);
            }
            catch (Exception exception) when (exception is InvalidOperationException or ArgumentException)
            {
                failures.Add(exception.Message);
            }
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }

    private static void AddDuplicateNameFailures(
        IEnumerable<string?> names,
        string kind,
        ICollection<string> failures)
    {
        foreach (var duplicate in names
            .Where(static value => !string.IsNullOrWhiteSpace(value))
            .GroupBy(static value => value!, StringComparer.OrdinalIgnoreCase)
            .Where(static group => group.Count() > 1))
        {
            failures.Add($"Kafka configuration contains duplicate {kind} name '{duplicate.Key}' (names are case-insensitive).");
        }
    }
}

internal sealed class KafkaProducerClientsOptionsValidator : IValidateOptions<KafkaProducerClientsOptions>
{
    public ValidateOptionsResult Validate(string? name, KafkaProducerClientsOptions options)
    {
        var failures = new List<string>();
        var producers = options.Producers;

        if (producers is null)
            return ValidateOptionsResult.Fail("KafkaProducerClients: Producers must not be null.");

        foreach (var duplicate in producers
            .Select(static producer => producer?.Name)
            .Where(static value => !string.IsNullOrWhiteSpace(value))
            .GroupBy(static value => value!, StringComparer.OrdinalIgnoreCase)
            .Where(static group => group.Count() > 1))
        {
            failures.Add($"Kafka configuration contains duplicate producer name '{duplicate.Key}' (names are case-insensitive).");
        }

        for (var index = 0; index < producers.Count; index++)
        {
            var producer = producers[index];
            if (producer is null)
            {
                failures.Add($"KafkaProducerClients: Producers[{index}] must not be null.");
                continue;
            }

            if (string.IsNullOrWhiteSpace(producer.Name))
                failures.Add($"KafkaProducerClients: Producers[{index}].Name is required.");

            try
            {
                KafkaProducerOptionsMapper.ToSettings(producer);
            }
            catch (Exception exception) when (exception is InvalidOperationException or ArgumentException)
            {
                failures.Add(exception.Message);
            }
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }
}
