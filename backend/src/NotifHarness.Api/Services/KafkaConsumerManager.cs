using System.Collections.Concurrent;
using NotifHarness.Api.Config;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// IHostedService singleton. Owns one KafkaConsumerService per env.
// Subscribes to EnvStore.OnAdded / OnRemoved so consumers come and go automatically,
// and exposes Play/Pause/Stop/Reread + GetStatus so the UI can drive them per env.
public sealed class KafkaConsumerManager : IHostedService
{
    private readonly EnvStore _envStore;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger<KafkaConsumerManager> _log;
    private readonly ConcurrentDictionary<string, KafkaConsumerService> _consumers = new(StringComparer.OrdinalIgnoreCase);

    public KafkaConsumerManager(
        EnvStore envStore,
        IServiceScopeFactory scopeFactory,
        ILoggerFactory loggerFactory,
        ILogger<KafkaConsumerManager> log)
    {
        _envStore = envStore;
        _scopeFactory = scopeFactory;
        _loggerFactory = loggerFactory;
        _log = log;
    }

    public Task StartAsync(CancellationToken ct)
    {
        _envStore.OnAdded += OnEnvAdded;
        _envStore.OnRemoved += OnEnvRemoved;

        // Auto-start consumers for every env already in the store (including the ones
        // rehydrated from SQLite at boot).
        foreach (var env in _envStore.All())
        {
            _ = OnEnvAdded(env);
        }
        _log.LogInformation("KafkaConsumerManager started");
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken ct)
    {
        _envStore.OnAdded -= OnEnvAdded;
        _envStore.OnRemoved -= OnEnvRemoved;

        var stops = _consumers.Values.Select(c => c.StopAsync()).ToArray();
        await Task.WhenAll(stops);
        foreach (var c in _consumers.Values) c.Dispose();
        _consumers.Clear();
        _log.LogInformation("KafkaConsumerManager stopped");
    }

    private Task OnEnvAdded(EnvConfig env)
    {
        var svc = new KafkaConsumerService(env, _scopeFactory, _loggerFactory.CreateLogger<KafkaConsumerService>());
        if (!_consumers.TryAdd(env.EnvId, svc))
        {
            svc.Dispose();
            return Task.CompletedTask;
        }
        return svc.StartAsync();
    }

    private async Task OnEnvRemoved(string envId)
    {
        if (_consumers.TryRemove(envId, out var svc))
        {
            await svc.StopAsync();
            svc.Dispose();
        }
    }

    // ---- UI-driven controls ----

    /// <summary>Resume from paused, restart from stopped, or no-op if already running.</summary>
    public async Task<ConsumerStatusDto?> PlayAsync(string envId)
    {
        var env = _envStore.Get(envId);
        if (env is null) return null;

        if (_consumers.TryGetValue(envId, out var existing))
        {
            if (existing.State == ConsumerState.Paused)
            {
                existing.Resume();
            }
            else if (existing.State == ConsumerState.Stopped || existing.State == ConsumerState.Failed)
            {
                // Re-create from current env config (picks up any edits since last start).
                await existing.StopAsync();
                existing.Dispose();
                _consumers.TryRemove(envId, out _);
                await SpawnAsync(env);
            }
            // Running / Starting: no-op.
        }
        else
        {
            await SpawnAsync(env);
        }
        return GetStatus(envId);
    }

    public ConsumerStatusDto? PauseAsync(string envId)
    {
        if (_envStore.Get(envId) is null) return null;
        if (_consumers.TryGetValue(envId, out var svc)) svc.Pause();
        return GetStatus(envId);
    }

    public async Task<ConsumerStatusDto?> ConsumerStopAsync(string envId)
    {
        if (_envStore.Get(envId) is null) return null;
        if (_consumers.TryRemove(envId, out var svc))
        {
            await svc.StopAsync();
            svc.Dispose();
        }
        return GetStatus(envId);
    }

    /// <summary>Seek-to-beginning on all assigned partitions. Idempotent.</summary>
    public ConsumerStatusDto? RereadAsync(string envId)
    {
        if (_envStore.Get(envId) is null) return null;
        if (_consumers.TryGetValue(envId, out var svc)) svc.RequestReread();
        return GetStatus(envId);
    }

    public ConsumerStatusDto? GetStatus(string envId)
    {
        if (_envStore.Get(envId) is null) return null;
        if (_consumers.TryGetValue(envId, out var svc))
        {
            return new ConsumerStatusDto(
                EnvId: envId,
                State: svc.State,
                StartedAt: svc.StartedAt,
                LastActivityAt: svc.LastActivityAt,
                LastError: svc.LastError,
                Assignment: svc.Assignment);
        }
        return new ConsumerStatusDto(envId, ConsumerState.Stopped, null, null, null, Array.Empty<string>());
    }

    private Task SpawnAsync(EnvConfig env)
    {
        var svc = new KafkaConsumerService(env, _scopeFactory, _loggerFactory.CreateLogger<KafkaConsumerService>());
        _consumers[env.EnvId] = svc;
        return svc.StartAsync();
    }
}

public record ConsumerStatusDto(
    string EnvId,
    ConsumerState State,
    DateTimeOffset? StartedAt,
    DateTimeOffset? LastActivityAt,
    string? LastError,
    IReadOnlyList<string> Assignment);
