using Confluent.Kafka;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Pipeline;

namespace NotifHarness.Api.Services;

// Lifecycle states the manager + UI care about.
public enum ConsumerState
{
    Stopped,    // no service instance, or instance ran to completion
    Starting,   // CTS created, task spawned, not yet inside the consume loop
    Running,    // inside the loop, actively consuming (or polling while idle)
    Paused,     // Pause() was called; loop still polls but no records flow
    Failed,     // loop exited due to an unrecoverable error
}

// One instance per env. Owned by KafkaConsumerManager. Runs the consume loop on
// a background Task using a private CTS; cancel via StopAsync().
//
// Per-message: opens a DI scope, populates a MessageEnvelope from the Kafka record,
// invokes PipelineEngine. Offset is stored only when PipelineOutcome.CommitOffset is true
// (PRD §6.3, §7.3: at-least-once).
//
// Pause/Resume: Confluent.Kafka's Pause/Resume are thread-safe (librdkafka queues the request),
// so we expose them directly.
// Reread: Seek() is *also* queued by librdkafka and applies on the next consume, but it
// throws if there's no assignment yet. We use a flag the loop checks each iteration —
// gives us "seek as soon as we have an assignment" semantics for free.
public sealed class KafkaConsumerService : IDisposable
{
    private readonly EnvConfig _env;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<KafkaConsumerService> _log;
    private readonly CancellationTokenSource _cts = new();
    private Task? _task;
    private IConsumer<string, string>? _consumer;
    private volatile bool _rereadRequested;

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
    public ConsumerState State { get; private set; } = ConsumerState.Stopped;
    public DateTimeOffset? StartedAt { get; private set; }
    public DateTimeOffset? LastActivityAt { get; private set; }
    public string? LastError { get; private set; }
    public IReadOnlyList<string> Assignment => _consumer?.Assignment.Select(tp => tp.ToString()).ToArray()
        ?? Array.Empty<string>();

    public Task StartAsync()
    {
        if (_task is not null) return Task.CompletedTask;
        State = ConsumerState.Starting;
        StartedAt = DateTimeOffset.UtcNow;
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
        finally
        {
            State = ConsumerState.Stopped;
            _consumer = null;
        }
    }

    public void Pause()
    {
        var c = _consumer;
        if (c is null) return;
        try
        {
            c.Pause(c.Assignment);
            State = ConsumerState.Paused;
            _log.LogInformation("paused consumer for env {EnvId} ({PartitionCount} partitions)", _env.EnvId, c.Assignment.Count);
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "pause failed for env {EnvId}", _env.EnvId);
        }
    }

    public void Resume()
    {
        var c = _consumer;
        if (c is null) return;
        try
        {
            c.Resume(c.Assignment);
            State = ConsumerState.Running;
            _log.LogInformation("resumed consumer for env {EnvId}", _env.EnvId);
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "resume failed for env {EnvId}", _env.EnvId);
        }
    }

    /// <summary>
    /// Request the loop to Seek(Beginning) on all assigned partitions on its next iteration.
    /// Fire-and-forget — if there's no assignment yet, the flag stays set until there is.
    /// Affects local read position only; does NOT alter committed offsets in Kafka.
    /// </summary>
    public void RequestReread()
    {
        _rereadRequested = true;
        _log.LogInformation("reread requested for env {EnvId} — will seek to beginning on next poll", _env.EnvId);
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

        IConsumer<string, string>? consumer = null;
        try
        {
            consumer = new ConsumerBuilder<string, string>(cfg)
                .SetErrorHandler((_, e) =>
                {
                    LastError = e.Reason;
                    _log.LogError("Kafka error (env {EnvId}): {Reason}", _env.EnvId, e.Reason);
                })
                .Build();
            _consumer = consumer;

            consumer.Subscribe(_env.Kafka.Topic);
            State = ConsumerState.Running;
            _log.LogInformation("consumer for env {EnvId} subscribed to topic '{Topic}' on {Bootstrap}",
                _env.EnvId, _env.Kafka.Topic, cfg.BootstrapServers);
        }
        catch (Exception ex)
        {
            LastError = ex.Message;
            State = ConsumerState.Failed;
            _log.LogError(ex, "consumer for env {EnvId} failed to subscribe", _env.EnvId);
            return;
        }

        // Poll-based loop (1s timeout) so we can apply queued seek requests even when
        // no records are flowing (e.g. while paused or while the topic is empty).
        while (!ct.IsCancellationRequested)
        {
            if (_rereadRequested && consumer.Assignment.Count > 0)
            {
                _rereadRequested = false;
                try
                {
                    foreach (var tp in consumer.Assignment)
                    {
                        consumer.Seek(new TopicPartitionOffset(tp, Offset.Beginning));
                    }
                    _log.LogInformation("env {EnvId}: seeked {N} partition(s) to beginning",
                        _env.EnvId, consumer.Assignment.Count);
                }
                catch (Exception ex)
                {
                    _log.LogWarning(ex, "seek to beginning failed for env {EnvId}", _env.EnvId);
                }
            }

            ConsumeResult<string, string>? result;
            try
            {
                result = consumer.Consume(TimeSpan.FromSeconds(1));
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (ConsumeException ex)
            {
                LastError = ex.Error.Reason;
                _log.LogWarning(ex, "Consume error on env {EnvId}; continuing", _env.EnvId);
                continue;
            }

            if (result is null || result.IsPartitionEOF) continue;       // poll timeout / EOF

            LastActivityAt = DateTimeOffset.UtcNow;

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

        State = ConsumerState.Stopped;
    }

    public void Dispose()
    {
        _cts.Dispose();
    }
}
