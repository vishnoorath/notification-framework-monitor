using System.Diagnostics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// Quick Kafka connectivity probe used by POST /api/envs/{id}/test/kafka.
// Builds a transient AdminClient and asks for the topic's metadata with a short timeout.
public sealed class KafkaTester
{
    private readonly ILogger<KafkaTester> _log;
    public KafkaTester(ILogger<KafkaTester> log) => _log = log;

    public async Task<KafkaTestResult> TestAsync(EnvConfig env, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        try
        {
            var cfg = new AdminClientConfig
            {
                BootstrapServers = $"{env.Kafka.BrokerHost}:{env.Kafka.Port}",
                SocketTimeoutMs = 5000,
            };
            using var admin = new AdminClientBuilder(cfg).Build();
            var meta = await Task.Run(() => admin.GetMetadata(env.Kafka.Topic, TimeSpan.FromSeconds(5)), ct);

            sw.Stop();
            var topic = meta.Topics.FirstOrDefault(t => string.Equals(t.Topic, env.Kafka.Topic, StringComparison.OrdinalIgnoreCase));
            return new KafkaTestResult(
                Ok: true,
                LatencyMs: sw.ElapsedMilliseconds,
                Bootstrap: cfg.BootstrapServers,
                BrokerCount: meta.Brokers.Count,
                Topic: env.Kafka.Topic,
                TopicExists: topic is not null,
                PartitionCount: topic?.Partitions.Count ?? 0,
                Error: null);
        }
        catch (Exception ex)
        {
            sw.Stop();
            _log.LogWarning(ex, "test/kafka failed for env {EnvId}", env.EnvId);
            return new KafkaTestResult(
                Ok: false, LatencyMs: sw.ElapsedMilliseconds,
                Bootstrap: $"{env.Kafka.BrokerHost}:{env.Kafka.Port}",
                BrokerCount: 0, Topic: env.Kafka.Topic, TopicExists: false, PartitionCount: 0,
                Error: ex.Message);
        }
    }
}

public record KafkaTestResult(
    bool Ok,
    long LatencyMs,
    string Bootstrap,
    int BrokerCount,
    string Topic,
    bool TopicExists,
    int PartitionCount,
    string? Error);
