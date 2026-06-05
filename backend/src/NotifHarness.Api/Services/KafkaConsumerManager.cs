using System.Collections.Concurrent;
using NotifHarness.Api.Config;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// IHostedService singleton. Owns one KafkaConsumerService per env.
// Subscribes to EnvStore.OnAdded / OnRemoved so consumers come and go automatically.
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

        // If any envs are already in the store (e.g. after a future persistence layer), start them.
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
}
