using Microsoft.AspNetCore.Mvc;
using NotifHarness.Api.Config;
using NotifHarness.Api.Domain;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Controllers;

[ApiController]
[Route("api/envs")]
public sealed class EnvsController : ControllerBase
{
    private readonly EnvStore _envs;
    private readonly SqlMetadataCache _sql;
    private readonly RedisCache _redis;
    private readonly KafkaTester _kafkaTester;
    private readonly MessageRing _ring;
    private readonly ILogger<EnvsController> _log;

    public EnvsController(EnvStore envs, SqlMetadataCache sql, RedisCache redis, KafkaTester kafkaTester, MessageRing ring, ILogger<EnvsController> log)
    {
        _envs = envs;
        _sql = sql;
        _redis = redis;
        _kafkaTester = kafkaTester;
        _ring = ring;
        _log = log;
    }

    // POST /api/envs — PRD §8 endpoint #1
    [HttpPost]
    public ActionResult<CreateEnvResponse> Create([FromBody] CreateEnvRequest req)
    {
        if (req?.Kafka is null || req.Sql is null)
            return Problem(detail: "kafka and sql sections are required", statusCode: 400);
        if (string.IsNullOrWhiteSpace(req.Kafka.BrokerHost) || req.Kafka.Port <= 0 || string.IsNullOrWhiteSpace(req.Kafka.Topic))
            return Problem(detail: "kafka.brokerHost, kafka.port, kafka.topic are required", statusCode: 400);
        if (string.IsNullOrWhiteSpace(req.Sql.Server) || string.IsNullOrWhiteSpace(req.Sql.Database))
            return Problem(detail: "sql.server, sql.database are required", statusCode: 400);
        if (req.Sql.Auth == SqlAuthMode.Sql && string.IsNullOrEmpty(req.Sql.Username))
            return Problem(detail: "sql.username is required when sql.auth = 'sql'", statusCode: 400);

        var env = new EnvConfig(
            EnvId: EnvStore.NewEnvId(),
            Name: req.Name,
            Kafka: new KafkaConfig(req.Kafka.BrokerHost, req.Kafka.Port, req.Kafka.Topic, req.Kafka.OffsetReset, req.Kafka.ConsumerGroup),
            Sql: new SqlConfig(req.Sql.Server, req.Sql.Database, req.Sql.Auth, req.Sql.Username, req.Sql.Password, req.Sql.TrustServerCert),
            CreatedAt: DateTimeOffset.UtcNow);

        _envs.Add(env);
        _log.LogInformation("created env {EnvId} ({Name})", env.EnvId, env.Name);
        return Ok(new CreateEnvResponse(env.EnvId));
    }

    // GET /api/envs — PRD §8 endpoint #2
    [HttpGet]
    public ActionResult<IEnumerable<EnvConfigSanitized>> List() =>
        Ok(_envs.All().Select(e => e.Sanitize()));

    // GET /api/envs/{id} — PRD §8 endpoint #3 (passwords NEVER echoed back)
    [HttpGet("{id}")]
    public ActionResult<EnvConfigSanitized> Get(string id)
    {
        var env = _envs.Get(id);
        if (env is null) return NotFound();
        return Ok(env.Sanitize());
    }

    // DELETE /api/envs/{id} — PRD §8 endpoint #4
    // Also: clear Redis keys + ring buffer. Kafka consumer teardown happens via EnvStore.OnRemoved.
    [HttpDelete("{id}")]
    public async Task<IActionResult> Delete(string id, CancellationToken ct)
    {
        if (!_envs.Remove(id)) return NotFound();
        await _redis.DeleteEnvAsync(id, ct);
        _ring.RemoveEnv(id);
        _log.LogInformation("removed env {EnvId}", id);
        return NoContent();
    }

    // PUT /api/envs/{id} — edit env. Persisted to SQLite; the running Kafka consumer
    // is NOT touched (use Stop + Play on the Live page to apply config changes).
    // Password: omit or leave blank in the request to keep the existing one.
    [HttpPut("{id}")]
    public ActionResult<EnvConfigSanitized> Update(string id, [FromBody] CreateEnvRequest req)
    {
        var existing = _envs.Get(id);
        if (existing is null) return NotFound();
        if (req?.Kafka is null || req.Sql is null)
            return Problem(detail: "kafka and sql sections are required", statusCode: 400);
        if (string.IsNullOrWhiteSpace(req.Kafka.BrokerHost) || req.Kafka.Port <= 0 || string.IsNullOrWhiteSpace(req.Kafka.Topic))
            return Problem(detail: "kafka.brokerHost, kafka.port, kafka.topic are required", statusCode: 400);
        if (string.IsNullOrWhiteSpace(req.Sql.Server) || string.IsNullOrWhiteSpace(req.Sql.Database))
            return Problem(detail: "sql.server, sql.database are required", statusCode: 400);
        if (req.Sql.Auth == SqlAuthMode.Sql && string.IsNullOrEmpty(req.Sql.Username))
            return Problem(detail: "sql.username is required when sql.auth = 'sql'", statusCode: 400);

        // Password preserve-on-blank: if the client didn't send a new one, keep the stored value.
        var nextPassword = string.IsNullOrEmpty(req.Sql.Password) ? existing.Sql.Password : req.Sql.Password;

        var updated = existing with
        {
            Name = req.Name,
            Kafka = new KafkaConfig(req.Kafka.BrokerHost, req.Kafka.Port, req.Kafka.Topic, req.Kafka.OffsetReset, req.Kafka.ConsumerGroup),
            Sql = new SqlConfig(req.Sql.Server, req.Sql.Database, req.Sql.Auth, req.Sql.Username, nextPassword, req.Sql.TrustServerCert),
            // EnvId and CreatedAt are preserved.
        };

        var result = _envs.Update(updated);
        if (result is null) return NotFound();
        _log.LogInformation("updated env {EnvId} ({Name}) — consumer NOT restarted (use Stop + Play to apply)", id, result.Name);
        return Ok(result.Sanitize());
    }

    // POST /api/envs/{id}/test/kafka — PRD §8 endpoint #5
    [HttpPost("{id}/test/kafka")]
    public async Task<ActionResult<KafkaTestResult>> TestKafka(string id, CancellationToken ct)
    {
        var env = _envs.Get(id);
        if (env is null) return NotFound();
        var result = await _kafkaTester.TestAsync(env, ct);
        return Ok(result);
    }

    // POST /api/envs/{id}/test/sql — PRD §8 endpoint #6
    // Confirms connectivity, returns the table list, AND triggers a reload (PRD §6.5).
    [HttpPost("{id}/test/sql")]
    public async Task<ActionResult<SqlTestResult>> TestSql(string id, CancellationToken ct)
    {
        var env = _envs.Get(id);
        if (env is null) return NotFound();
        var result = await _sql.TestAsync(env, ct);
        return Ok(result);
    }

    // POST /api/envs/{id}/reload-cache — PRD §8 endpoint #7
    [HttpPost("{id}/reload-cache")]
    public async Task<ActionResult<ReloadResult>> ReloadCache(string id, CancellationToken ct)
    {
        var env = _envs.Get(id);
        if (env is null) return NotFound();
        var result = await _sql.ReloadAsync(env, ct);
        return Ok(result);
    }

    // GET /api/envs/{id}/meta/counts — PRD §8 endpoint #8
    [HttpGet("{id}/meta/counts")]
    public async Task<ActionResult<object>> Counts(string id, CancellationToken ct)
    {
        if (_envs.Get(id) is null) return NotFound();
        var (meta, lang) = await _redis.CountsAsync(id, ct);
        return Ok(new { meta, lang });
    }

    // GET /api/envs/{id}/messages?limit=50 — PRD §8 endpoint #9
    // Recent messages from the in-memory ring (capped at MessageRingCapacity, default 500).
    [HttpGet("{id}/messages")]
    public ActionResult<IReadOnlyList<MessageSummary>> Messages(string id, [FromQuery] int limit = 50)
    {
        if (_envs.Get(id) is null) return NotFound();
        return Ok(_ring.Recent(id, limit));
    }
}

// ---- request / response DTOs ----

public sealed record CreateEnvRequest(
    string? Name,
    KafkaConfigDto Kafka,
    SqlConfigDto Sql);

public sealed record KafkaConfigDto(
    string BrokerHost,
    int Port,
    string Topic,
    OffsetReset OffsetReset,
    string? ConsumerGroup);

public sealed record SqlConfigDto(
    string Server,
    string Database,
    SqlAuthMode Auth,
    string? Username,
    string? Password,
    bool TrustServerCert);

public sealed record CreateEnvResponse(string EnvId);
