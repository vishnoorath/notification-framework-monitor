using System.Diagnostics;
using Microsoft.Data.SqlClient;
using NotifHarness.Api.Config;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Pipeline.Stages;

// Stage 06 — sql_exec. Runs every SqlBlock (from Parsed.SQLText.Blocks plus any inline
// blocks discovered by InputMapStage) against the env's real SQL Server.
//
// PRD §10 acceptance: row 10010's CAST(... AS NAVARCHAR(10)) bug MUST surface as a FAIL
// here with the SQL exception text. We deliberately don't sanitise or skip on error —
// that's the whole point of the harness.
public sealed class SqlExecStage : IStage
{
    private readonly EnvStore _envStore;
    private readonly ILogger<SqlExecStage> _log;

    public SqlExecStage(EnvStore envStore, ILogger<SqlExecStage> log)
    {
        _envStore = envStore;
        _log = log;
    }

    public string Name => "sql_exec";

    public async Task RunAsync(MessageEnvelope env, StageContext ctx, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        var startedAt = DateTimeOffset.UtcNow;

        var blocks = MergeBlocks(env);
        if (blocks.Count == 0)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: new { executed = 0 }, Error: null));
            return;
        }

        var envCfg = _envStore.Get(env.EnvId);
        if (envCfg is null)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: null, Output: null, Error: $"env '{env.EnvId}' has been removed"));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
            return;
        }

        var connStr = SqlConnectionStringFactory.Build(envCfg.Sql);
        var executedSummary = new Dictionary<string, object?>(blocks.Count);

        await using var conn = new SqlConnection(connStr);
        try
        {
            await conn.OpenAsync(ct);
        }
        catch (Exception ex)
        {
            ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                startedAt, sw.ElapsedMilliseconds,
                Input: new { blocks = blocks.Keys.ToArray() }, Output: null,
                Error: $"connection failed: {ex.Message}"));
            ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
            return;
        }

        // Track every block that was supposed to run so we can label the
        // unexecuted tail when a block returns no rows. Dictionary iteration
        // order in C# matches insertion order (sql1, sql2, sql3, …) so the
        // tail is well-defined without resorting to a sort.
        var allKeys = blocks.Keys.ToList();

        for (var i = 0; i < allKeys.Count; i++)
        {
            var sqlKey = allKeys[i];
            var block = blocks[sqlKey];
            try
            {
                var row = await ExecuteBlockAsync(conn, block, env.InputResult, ct);
                env.SqlResults[sqlKey] = row;
                var rowFound = row.Count > 0;
                executedSummary[sqlKey] = new { columns = row.Keys.ToArray(), rowFound };

                if (!rowFound)
                {
                    // Empty result is treated as a chain failure: the block
                    // ran cleanly but the lookup didn't return the row that
                    // downstream stages (output_map, route_substitute,
                    // dispatch) depend on. Short-circuit and label the
                    // never-executed tail in the output so the operator
                    // can see exactly which links were skipped because of
                    // this one.
                    var skipped = allKeys.GetRange(i + 1, allKeys.Count - i - 1).ToArray();

                    _log.LogInformation(
                        "sql block {SqlKey} returned no rows for env {EnvId} (msg {MessageId}); short-circuiting {SkippedCount} subsequent block(s)",
                        sqlKey, env.EnvId, env.MessageId, skipped.Length);

                    ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                        startedAt, sw.ElapsedMilliseconds,
                        Input: new
                        {
                            blocks = allKeys.ToArray(),
                            failedBlock = sqlKey,
                            stmt = block.Stmt,
                            params_ = block.Params,
                        },
                        Output: new { executed = executedSummary, skipped },
                        Error: $"block '{sqlKey}' returned no rows"));
                    ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
                    return;
                }
            }
            catch (Exception ex)
            {
                _log.LogWarning(ex, "sql block {SqlKey} failed", sqlKey);
                var skipped = allKeys.GetRange(i + 1, allKeys.Count - i - 1).ToArray();
                ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Fail,
                    startedAt, sw.ElapsedMilliseconds,
                    Input: new
                    {
                        blocks = allKeys.ToArray(),
                        failedBlock = sqlKey,
                        stmt = block.Stmt,
                        params_ = block.Params,
                    },
                    Output: new { partial = executedSummary, skipped },
                    Error: ex.Message));
                ctx.ShortCircuit = new PipelineShortCircuit { Status = StageStatus.Fail };
                return;
            }
        }

        ctx.Emit(new WorkflowEvent(env.MessageId, env.EnvId, Name, StageStatus.Ok,
            startedAt, sw.ElapsedMilliseconds,
            Input: new { blocks = blocks.Keys.ToArray() },
            Output: new { executed = executedSummary, results = env.SqlResults },
            Error: null));
    }

    private static Dictionary<string, SqlBlock> MergeBlocks(MessageEnvelope env)
    {
        var merged = new Dictionary<string, SqlBlock>(StringComparer.OrdinalIgnoreCase);
        if (env.Parsed?.SQLText.Blocks is { } base_)
        {
            foreach (var (k, v) in base_) merged[k] = v;
        }
        foreach (var (k, v) in env.InlineSqlBlocks) merged[k] = v;
        return merged;
    }

    private static async Task<Dictionary<string, object?>> ExecuteBlockAsync(
        SqlConnection conn, SqlBlock block, IReadOnlyDictionary<string, object?> inputs, CancellationToken ct)
    {
        await using var cmd = new SqlCommand(block.Stmt, conn) { CommandType = System.Data.CommandType.Text };
        foreach (var paramName in block.Params)
        {
            var value = inputs.TryGetValue(paramName, out var v) ? v : null;
            cmd.Parameters.AddWithValue($"@{paramName}", value ?? DBNull.Value);
        }

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        var result = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        if (!await reader.ReadAsync(ct)) return result;       // no rows → empty dict

        for (var i = 0; i < reader.FieldCount; i++)
        {
            var name = reader.GetName(i);
            var val = reader.IsDBNull(i) ? null : reader.GetValue(i);
            result[name] = val;
        }
        return result;
    }
}
