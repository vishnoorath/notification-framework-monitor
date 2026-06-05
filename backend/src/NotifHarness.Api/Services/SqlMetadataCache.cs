using System.Diagnostics;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// Pulls notification metadata from a real SQL Server, parses the JSON columns
// into typed records, and writes them to Redis for the pipeline to read.
//
// PRD §6.5: reload triggered on "Test" connect OR explicit /reload-cache.
//   - TestSql() calls ReloadAsync inline (so a Test → Reload single round-trip works).
//   - ReloadAsync is also called directly by POST /reload-cache.
public sealed class SqlMetadataCache
{
    private readonly RedisCache _redis;
    private readonly ILogger<SqlMetadataCache> _log;

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = null,                // metadata JSON keys are PascalCase in seed data (Stmt, Params)
        PropertyNameCaseInsensitive = true,
    };

    public SqlMetadataCache(RedisCache redis, ILogger<SqlMetadataCache> log)
    {
        _redis = redis;
        _log = log;
    }

    // Connectivity probe used by POST /api/envs/{id}/test/sql. Returns table list
    // AND triggers a Reload (PRD §6.5). The reload result is folded into the response.
    public async Task<SqlTestResult> TestAsync(EnvConfig env, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        try
        {
            var tables = await ListTablesAsync(env, ct);
            var reload = await ReloadAsync(env, ct);
            sw.Stop();
            return new SqlTestResult(true, sw.ElapsedMilliseconds, tables, Error: null, Reload: reload);
        }
        catch (Exception ex)
        {
            sw.Stop();
            _log.LogWarning(ex, "test/sql failed for env {EnvId}", env.EnvId);
            return new SqlTestResult(false, sw.ElapsedMilliseconds, Array.Empty<string>(), Error: ex.Message, Reload: null);
        }
    }

    public async Task<IReadOnlyList<string>> ListTablesAsync(EnvConfig env, CancellationToken ct)
    {
        var connStr = SqlConnectionStringFactory.Build(env.Sql);
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);

        const string sql = @"
            SELECT TABLE_SCHEMA + '.' + TABLE_NAME AS FullName
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            ORDER BY FullName";
        await using var cmd = new SqlCommand(sql, conn);
        await using var reader = await cmd.ExecuteReaderAsync(ct);

        var tables = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            tables.Add(reader.GetString(0));
        }
        return tables;
    }

    // Reads both metadata tables, parses every JSON column for every active row,
    // writes the bundle to Redis. Per-row parse failures are warnings, not fatal.
    public async Task<ReloadResult> ReloadAsync(EnvConfig env, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var warnings = new List<string>();
        var connStr = SqlConnectionStringFactory.Build(env.Sql);

        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);

        var metas = await ReadMetasAsync(conn, ct);
        var parsedMetas = new List<(NotificationFrameworkMetaData Raw, ParsedFramework? Parsed)>(metas.Count);
        foreach (var raw in metas)
        {
            try
            {
                parsedMetas.Add((raw, ParseFramework(raw)));
            }
            catch (Exception ex)
            {
                warnings.Add($"row {raw.NotificationFrameworkMetaDataId} ({raw.UrlPath}): parse failed — {ex.Message}");
                parsedMetas.Add((raw, null));
            }
        }

        var langs = await ReadLangsAsync(conn, ct);

        await _redis.WriteAllAsync(env.EnvId, metas, parsedMetas, langs, ct);

        sw.Stop();
        _log.LogInformation("reload {EnvId}: {MetaCount} meta + {LangCount} lang in {Ms} ms ({Warn} warnings)",
            env.EnvId, metas.Count, langs.Count, sw.ElapsedMilliseconds, warnings.Count);

        return new ReloadResult(true, sw.ElapsedMilliseconds, metas.Count, langs.Count, warnings);
    }

    // ---- DB readers ----

    private static async Task<List<NotificationFrameworkMetaData>> ReadMetasAsync(SqlConnection conn, CancellationToken ct)
    {
        const string sql = @"
            SELECT NotificationFrameworkMetaDataId, UrlPath, SourceApplication,
                   GuardCondition, InputMapping, SQLText, SQLClass,
                   OutputMapping, ReceiverMapping, AppRoute, IsActive
            FROM tbl_NotificationFrameworkMetaData
            WHERE IsActive = 1";
        await using var cmd = new SqlCommand(sql, conn);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var rows = new List<NotificationFrameworkMetaData>();
        while (await r.ReadAsync(ct))
        {
            rows.Add(new NotificationFrameworkMetaData(
                NotificationFrameworkMetaDataId: r.GetInt64(0),
                UrlPath:                         r.GetString(1),
                SourceApplication:               r.GetString(2),
                GuardConditionJson:              r.IsDBNull(3) ? null : r.GetString(3),
                InputMappingJson:                r.GetString(4),
                SQLTextJson:                     r.GetString(5),
                SQLClass:                        r.GetString(6),
                OutputMappingJson:               r.GetString(7),
                ReceiverMappingJson:             r.GetString(8),
                AppRoute:                        r.GetString(9),
                IsActive:                        r.GetBoolean(10)));
        }
        return rows;
    }

    private static async Task<List<MessageLangVariant>> ReadLangsAsync(SqlConnection conn, CancellationToken ct)
    {
        const string sql = @"
            SELECT MessageLangVariantId, NotificationFrameworkMetaDataId, LangCode,
                   TransmissionType, Msg91TemplateId, PushNotifHeader, PushNotifBody, IsActive
            FROM tbl_MessageLangVariant
            WHERE IsActive = 1";
        await using var cmd = new SqlCommand(sql, conn);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var rows = new List<MessageLangVariant>();
        while (await r.ReadAsync(ct))
        {
            rows.Add(new MessageLangVariant(
                MessageLangVariantId:            r.GetInt64(0),
                NotificationFrameworkMetaDataId: r.GetInt64(1),
                LangCode:                        r.GetString(2),
                TransmissionType:                r.GetString(3),
                Msg91TemplateId:                 r.IsDBNull(4) ? null : r.GetString(4),
                PushNotifHeader:                 r.IsDBNull(5) ? null : r.GetString(5),
                PushNotifBody:                   r.IsDBNull(6) ? null : r.GetString(6),
                IsActive:                        r.GetBoolean(7)));
        }
        return rows;
    }

    // ---- JSON parsing of the 5 JSON columns into typed records ----
    public static ParsedFramework ParseFramework(NotificationFrameworkMetaData raw)
    {
        // GuardCondition column shape: { "expr": "..." } or null
        GuardCondition? guard = null;
        if (!string.IsNullOrWhiteSpace(raw.GuardConditionJson))
        {
            using var doc = JsonDocument.Parse(raw.GuardConditionJson);
            if (doc.RootElement.TryGetProperty("expr", out var exprEl) && exprEl.ValueKind == JsonValueKind.String)
            {
                guard = new GuardCondition(exprEl.GetString()!);
            }
        }

        // InputMapping: arbitrary JSON object — values may be scalar (Form A/B/C/D expression)
        // or an embedded SqlBlock object ({Stmt, Params}). Stored as JsonElement.
        var input = ParseObjectAsElements(raw.InputMappingJson);

        // SQLText: { "sql1": {Stmt, Params: []}, ... }
        var sqlText = ParseSqlText(raw.SQLTextJson);

        // OutputMapping / ReceiverMapping: { key: "expr string", ... }
        var output = ParseStringMap(raw.OutputMappingJson);
        var receiver = ParseStringMap(raw.ReceiverMappingJson);

        return new ParsedFramework(
            new InputMapping(input),
            sqlText,
            new OutputMapping(output),
            new ReceiverMapping(receiver),
            guard,
            raw.AppRoute);
    }

    private static Dictionary<string, JsonElement> ParseObjectAsElements(string json)
    {
        var result = new Dictionary<string, JsonElement>();
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Object) return result;
        foreach (var prop in doc.RootElement.EnumerateObject())
        {
            result[prop.Name] = prop.Value.Clone();
        }
        return result;
    }

    private static SQLText ParseSqlText(string json)
    {
        var blocks = new Dictionary<string, SqlBlock>();
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Object) return new SQLText(blocks);
        foreach (var prop in doc.RootElement.EnumerateObject())
        {
            var stmt = prop.Value.GetProperty("Stmt").GetString() ?? "";
            var paramsArr = prop.Value.TryGetProperty("Params", out var p) && p.ValueKind == JsonValueKind.Array
                ? p.EnumerateArray().Select(e => e.GetString() ?? "").ToArray()
                : Array.Empty<string>();
            blocks[prop.Name] = new SqlBlock(stmt, paramsArr);
        }
        return new SQLText(blocks);
    }

    private static Dictionary<string, string> ParseStringMap(string json)
    {
        var result = new Dictionary<string, string>();
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Object) return result;
        foreach (var prop in doc.RootElement.EnumerateObject())
        {
            result[prop.Name] = prop.Value.ValueKind == JsonValueKind.String
                ? prop.Value.GetString() ?? ""
                : prop.Value.GetRawText();
        }
        return result;
    }
}

// ---- DTOs ----
public record SqlTestResult(
    bool Ok,
    long LatencyMs,
    IReadOnlyList<string> Tables,
    string? Error,
    ReloadResult? Reload);

public record ReloadResult(
    bool Ok,
    long DurationMs,
    int MetaCount,
    int LangCount,
    IReadOnlyList<string> Warnings);
