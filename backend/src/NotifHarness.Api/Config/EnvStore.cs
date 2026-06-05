using System.Collections.Concurrent;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Config;

// In-memory env registry. Process-bound — restarting clears it (PRD §5: UI-mutable, no persistence file).
// Events fire so the Kafka consumer manager can start/stop per-env consumers.
public sealed class EnvStore
{
    private readonly ConcurrentDictionary<string, EnvConfig> _envs = new(StringComparer.OrdinalIgnoreCase);

    public event Func<EnvConfig, Task>? OnAdded;
    public event Func<string, Task>? OnRemoved;

    public EnvConfig Add(EnvConfig env)
    {
        if (!_envs.TryAdd(env.EnvId, env))
            throw new InvalidOperationException($"env '{env.EnvId}' already exists");
        _ = OnAdded?.Invoke(env);
        return env;
    }

    public bool Remove(string envId)
    {
        var removed = _envs.TryRemove(envId, out _);
        if (removed) _ = OnRemoved?.Invoke(envId);
        return removed;
    }

    public EnvConfig? Get(string envId) =>
        _envs.TryGetValue(envId, out var e) ? e : null;

    public IEnumerable<EnvConfig> All() => _envs.Values;

    public static string NewEnvId() => Guid.NewGuid().ToString("N")[..10];
}
