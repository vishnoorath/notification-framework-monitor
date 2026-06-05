using System.Text.Json;
using NotifHarness.Api.Domain;
using StackExchange.Redis;

namespace NotifHarness.Api.Services;

// Per-env-namespaced Redis store. PRD §6.5 specifies the key shape; we additionally:
//   1) Prefix every key with `notif:<envId>:` so multiple envs can coexist.
//   2) Store the byUrl value as JSON([...]) — same UrlPath can host multiple rows
//      (different SourceApplication); KeyMatchStage filters at read time.
//   3) Store lang variants as JSON([...]) per (frameworkId, langCode) since one
//      pair can have multiple TransmissionTypes (P + S).
public sealed class RedisCache
{
    private readonly IConnectionMultiplexer _mux;
    private readonly ILogger<RedisCache> _log;

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull,
    };

    public RedisCache(IConnectionMultiplexer mux, ILogger<RedisCache> log)
    {
        _mux = mux;
        _log = log;
    }

    private IDatabase Db => _mux.GetDatabase();

    public async Task<bool> PingAsync(CancellationToken ct = default)
    {
        try
        {
            var pong = await Db.PingAsync();
            return pong.TotalMilliseconds >= 0;
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "Redis ping failed");
            return false;
        }
    }

    // ---- key naming (per-env) ----
    internal static string KeyMeta(string envId, string urlPath)        => $"notif:{envId}:meta:byUrl:{urlPath}";
    internal static string KeyParsed(string envId, string urlPath)      => $"notif:{envId}:meta:parsed:byUrl:{urlPath}";
    internal static string KeyLang(string envId, long fwId, string lang)=> $"notif:{envId}:lang:{fwId}:{lang}";
    internal static string KeyAll(string envId)                         => $"notif:{envId}:meta:all";
    internal static string KeyLangIndex(string envId, long fwId)        => $"notif:{envId}:lang:{fwId}:index";
    internal static string KeyPattern(string envId)                     => $"notif:{envId}:*";

    // ---- write path: replace-all-then-write, called by SqlMetadataCache.ReloadAsync ----
    public async Task WriteAllAsync(
        string envId,
        IReadOnlyList<NotificationFrameworkMetaData> metas,
        IReadOnlyList<(NotificationFrameworkMetaData Raw, ParsedFramework? Parsed)> parsedMetas,
        IReadOnlyList<MessageLangVariant> langs,
        CancellationToken ct = default)
    {
        // Step 1: nuke this env's keys to avoid stale rows
        await DeleteEnvAsync(envId, ct);

        // Step 2: group by URL and write meta + parsed
        var byUrl = parsedMetas
            .GroupBy(p => p.Raw.UrlPath, StringComparer.OrdinalIgnoreCase)
            .ToList();

        var batch = Db.CreateBatch();
        var tasks = new List<Task>();

        foreach (var grp in byUrl)
        {
            var raws = grp.Select(g => g.Raw).ToArray();
            var parsedGroup = grp.Select(g => g.Parsed).ToArray();
            tasks.Add(batch.StringSetAsync(KeyMeta(envId, grp.Key), JsonSerializer.Serialize(raws, JsonOpts)));
            tasks.Add(batch.StringSetAsync(KeyParsed(envId, grp.Key), JsonSerializer.Serialize(parsedGroup, JsonOpts)));
        }

        // Lang variants: group by (frameworkId, langCode) — same pair can hold multiple TransmissionTypes
        var langByPair = langs
            .GroupBy(l => (l.NotificationFrameworkMetaDataId, l.LangCode), TupleEqualityComparer<long, string>.Default);

        var indexByFw = new Dictionary<long, HashSet<string>>();
        foreach (var grp in langByPair)
        {
            var (fwId, lang) = grp.Key;
            var arr = grp.ToArray();
            tasks.Add(batch.StringSetAsync(KeyLang(envId, fwId, lang), JsonSerializer.Serialize(arr, JsonOpts)));
            if (!indexByFw.TryGetValue(fwId, out var set))
            {
                set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                indexByFw[fwId] = set;
            }
            set.Add(lang);
        }
        foreach (var (fwId, set) in indexByFw)
        {
            tasks.Add(batch.SetAddAsync(KeyLangIndex(envId, fwId), set.Select(s => (RedisValue)s).ToArray()));
        }

        // Warm-up "all" key
        tasks.Add(batch.StringSetAsync(KeyAll(envId), JsonSerializer.Serialize(metas, JsonOpts)));

        batch.Execute();
        await Task.WhenAll(tasks);
    }

    // ---- read path ----
    public async Task<(NotificationFrameworkMetaData Raw, ParsedFramework? Parsed)?> GetByUrlAsync(
        string envId, string urlPath, string sourceApp, CancellationToken ct = default)
    {
        var rawJson = await Db.StringGetAsync(KeyMeta(envId, urlPath));
        var parsedJson = await Db.StringGetAsync(KeyParsed(envId, urlPath));
        if (rawJson.IsNullOrEmpty || parsedJson.IsNullOrEmpty) return null;

        var raws = JsonSerializer.Deserialize<NotificationFrameworkMetaData[]>(rawJson!, JsonOpts);
        var parsed = JsonSerializer.Deserialize<ParsedFramework?[]>(parsedJson!, JsonOpts);
        if (raws is null || parsed is null) return null;

        for (var i = 0; i < raws.Length; i++)
        {
            if (raws[i].IsActive && string.Equals(raws[i].SourceApplication, sourceApp, StringComparison.OrdinalIgnoreCase))
                return (raws[i], parsed[i]);
        }
        return null;
    }

    public async Task<IReadOnlyList<MessageLangVariant>> GetLangsAsync(string envId, long fwId, string langCode, CancellationToken ct = default)
    {
        var json = await Db.StringGetAsync(KeyLang(envId, fwId, langCode));
        if (json.IsNullOrEmpty) return Array.Empty<MessageLangVariant>();
        return JsonSerializer.Deserialize<MessageLangVariant[]>(json!, JsonOpts)?.Where(l => l.IsActive).ToArray()
               ?? Array.Empty<MessageLangVariant>();
    }

    // ---- counts: meta = count of unique UrlPaths; lang = total lang variant rows (any framework) ----
    public async Task<(int Meta, int Lang)> CountsAsync(string envId, CancellationToken ct = default)
    {
        var server = _mux.GetServer(_mux.GetEndPoints().First());
        var metaCount = 0;
        var langCount = 0;
        await foreach (var key in server.KeysAsync(pattern: $"notif:{envId}:meta:byUrl:*"))
        {
            metaCount++;
            _ = key; // unused
        }
        await foreach (var key in server.KeysAsync(pattern: $"notif:{envId}:lang:*"))
        {
            // exclude :index keys
            if (!((string)key!).EndsWith(":index")) langCount++;
        }
        return (metaCount, langCount);
    }

    public async Task DeleteEnvAsync(string envId, CancellationToken ct = default)
    {
        // Best-effort cleanup. If Redis is unreachable, swallow — the in-memory env is
        // already gone and the user should see DELETE succeed.
        try
        {
            var server = _mux.GetServer(_mux.GetEndPoints().First());
            var keys = new List<RedisKey>();
            await foreach (var key in server.KeysAsync(pattern: KeyPattern(envId)))
            {
                keys.Add(key);
            }
            if (keys.Count > 0) await Db.KeyDeleteAsync(keys.ToArray());
        }
        catch (Exception ex)
        {
            _log.LogWarning(ex, "DeleteEnvAsync({EnvId}): Redis cleanup skipped — {Reason}", envId, ex.Message);
        }
    }

    // ---- internal: tuple equality for grouping ----
    private sealed class TupleEqualityComparer<T1, T2> : IEqualityComparer<(T1, T2)>
        where T1 : notnull where T2 : notnull
    {
        public static readonly TupleEqualityComparer<T1, T2> Default = new();
        public bool Equals((T1, T2) x, (T1, T2) y) =>
            EqualityComparer<T1>.Default.Equals(x.Item1, y.Item1) &&
            (typeof(T2) == typeof(string)
                ? string.Equals((string?)(object?)x.Item2, (string?)(object?)y.Item2, StringComparison.OrdinalIgnoreCase)
                : EqualityComparer<T2>.Default.Equals(x.Item2, y.Item2));
        public int GetHashCode((T1, T2) obj) =>
            HashCode.Combine(obj.Item1,
                typeof(T2) == typeof(string)
                    ? ((string?)(object?)obj.Item2)?.ToLowerInvariant()?.GetHashCode() ?? 0
                    : obj.Item2.GetHashCode());
    }
}
