using System.Collections.Concurrent;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Config;

// In-memory registry of envs, backed by SQLite for persistence across restarts.
// Events fire so the Kafka consumer manager can start/stop per-env consumers.
//
// Hydration: on construction we load every persisted env into the dictionary,
// without firing OnAdded — KafkaConsumerManager.StartAsync iterates All() at
// startup and starts the consumers itself, so events would double-fire if we
// raised them here.
public sealed class EnvStore
{
    private readonly EnvRepository _repo;
    private readonly ILogger<EnvStore> _log;
    private readonly ConcurrentDictionary<string, EnvConfig> _envs = new(StringComparer.OrdinalIgnoreCase);

    public event Func<EnvConfig, Task>? OnAdded;
    public event Func<string, Task>? OnRemoved;

    public EnvStore(EnvRepository repo, ILogger<EnvStore> log)
    {
        _repo = repo;
        _log = log;
        foreach (var env in _repo.LoadAll())
        {
            _envs.TryAdd(env.EnvId, env);
        }
        _log.LogInformation("EnvStore hydrated {Count} env(s) from SQLite", _envs.Count);
    }

    public EnvConfig Add(EnvConfig env)
    {
        if (!_envs.TryAdd(env.EnvId, env))
            throw new InvalidOperationException($"env '{env.EnvId}' already exists");

        try
        {
            _repo.Insert(env);
        }
        catch
        {
            // Roll back the in-memory side so a failed persist doesn't leave a phantom env.
            _envs.TryRemove(env.EnvId, out _);
            throw;
        }

        _ = OnAdded?.Invoke(env);
        return env;
    }

    public bool Remove(string envId)
    {
        if (!_envs.TryRemove(envId, out _)) return false;
        try
        {
            _repo.Delete(envId);
        }
        catch (Exception ex)
        {
            // Persist layer failed but env is gone from memory. Log and continue;
            // a stale row at restart is harmless (it would re-appear in the cache and
            // a fresh DELETE would clean it up). Surface anyway for visibility.
            _log.LogWarning(ex, "EnvRepository.Delete({EnvId}) failed; SQLite row may be stale", envId);
        }
        _ = OnRemoved?.Invoke(envId);
        return true;
    }

    /// <summary>
    /// Persist + cache an edited env. Does NOT raise events — by design (the user
    /// asked for edit to leave the running Kafka consumer alone; the consumer keeps
    /// using the captured EnvConfig from its constructor until manually Stop+Play).
    /// </summary>
    public EnvConfig? Update(EnvConfig env)
    {
        if (!_envs.ContainsKey(env.EnvId)) return null;
        if (!_repo.Update(env)) return null;
        _envs[env.EnvId] = env;
        return env;
    }

    public EnvConfig? Get(string envId) =>
        _envs.TryGetValue(envId, out var e) ? e : null;

    public IEnumerable<EnvConfig> All() => _envs.Values;

    public static string NewEnvId() => Guid.NewGuid().ToString("N")[..10];
}
