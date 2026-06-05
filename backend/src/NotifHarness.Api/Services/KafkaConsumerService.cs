using Confluent.Kafka;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline;

namespace NotifHarness.Api.Services;

// One instance per env. Owned by KafkaConsumerManager. Runs the consume loop on
// a background Task using a private CTS; cancel via StopAsync().
//
// Per-message: opens a DI scope, populates a MessageEnvelope from the Kafka record,
// invokes PipelineEngine. Offset is stored only when PipelineOutcome.CommitOffset is true
// (PRD §6.3, §7.3: at-least-once).
public sealed class KafkaConsumerService : IDisposable
{
    private readonly EnvConfig _env;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<KafkaConsumerService> _log;
    private readonly CancellationTokenSource _cts = new();
    private Task? _task;

    public KafkaConsumerService(
        EnvConfig env,
        IServiceScopeFactory scopeFactory,
        ILogger<KafkaConsumerService> log)
    {
        _env = env;
        _scopeFactory = scopeFactory;
        _log = log;
    }

    public string EnvId => _env.EnvId;

    public Task StartAsync()
    {
        if (_task is not null) return Task.CompletedTask;
        _task = Task.Run(() => RunAsync(_cts.Token), _cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync()
    {
        if (_task is null) return;
        try
        {
            _cts.Cancel();
            await _task;
        }
        catch (OperationCanceledException) { /* expected */ }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "consumer for env {EnvId} threw during stop", _env.EnvId);
        }
    }

    private async Task RunAsync(CancellationToken ct)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = $"{_env.Kafka.BrokerHost}:{_env.Kafka.Port}",
            GroupId = _env.Kafka.ConsumerGroup ?? $"notif-harness-{_env.EnvId}",
            AutoOffsetReset = _env.Kafka.OffsetReset == OffsetReset.Earliest
                ? AutoOffsetReset.Earliest
                : AutoOffsetReset.Latest,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,        // manual offset store per message (PRD §7.3)
        };

        using var consumer = new ConsumerBuilder<string, string>(cfg)
            .SetErrorHandler((_, e) => _log.LogError("Kafka error (env {EnvId}): {Reason}", _env.EnvId, e.Reason))
            .Build();

        try
        {
            consumer.Subscribe(_env.Kafka.Topic);
            _log.LogInformation("consumer for env {EnvId} subscribed to topic '{Topic}' on {Bootstrap}",
                _env.EnvId, _env.Kafka.Topic, cfg.BootstrapServers);
        }
        catch (Exception ex)
        {
            _log.LogError(ex, "consumer for env {EnvId} failed to subscribe", _env.EnvId);
            return;
        }

        while (!ct.IsCancellationRequested)
        {
            ConsumeResult<string, string>? result = null;
            try
            {
                result = consumer.Consume(ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                _log.LogWarning(ex, "Consume error on env {EnvId}; continuing", _env.EnvId);
                continue;
            }

            if (result is null || result.IsPartitionEOF) continue;

            using var scope = _scopeFactory.CreateScope();
            var pipeline = scope.ServiceProvider.GetRequiredService<PipelineEngine>();

            var envelope = new MessageEnvelope
            {
                EnvId = _env.EnvId,
                Key = result.Message.Key,
                RawValue = result.Message.Value,
                Partition = result.Partition.Value,
                Offset = result.Offset.Value,
                KafkaTimestamp = result.Message.Timestamp.UtcDateTime,
            };

            try
            {
                var outcome = await pipeline.ExecuteAsync(envelope, ct);
                if (outcome.CommitOffset)
                {
                    consumer.StoreOffset(result);
                }
            }
            catch (Exception ex)
            {
                _log.LogError(ex, "pipeline crashed for env {EnvId} on msg {MessageId}; offset NOT stored",
                    _env.EnvId, envelope.MessageId);
            }
        }

        try { consumer.Close(); }
        catch (Exception ex) { _log.LogWarning(ex, "consumer.Close threw for env {EnvId}", _env.EnvId); }
    }

    public void Dispose()
    {
        _cts.Dispose();
    }
}
