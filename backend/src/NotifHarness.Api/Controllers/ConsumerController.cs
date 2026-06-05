using Microsoft.AspNetCore.Mvc;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Controllers;

// Per-env Kafka consumer controls. Backs the Play/Pause/Stop/Reread buttons on the Live page.
//   GET    /api/envs/{id}/consumer        → status
//   POST   /api/envs/{id}/consumer/play   → start or resume the consumer (idempotent)
//   POST   /api/envs/{id}/consumer/pause  → pause partition consumption (Kafka.Pause)
//   POST   /api/envs/{id}/consumer/stop   → tear down the consumer (rebalance)
//   POST   /api/envs/{id}/consumer/reread → seek-to-beginning on all assigned partitions
//
// Reread is local-only: it changes this consumer's read position; committed offsets
// in Kafka are untouched. On next restart, the consumer resumes from where it last
// committed before the reread. Use Stop + Play if you want to reset for real.
[ApiController]
[Route("api/envs/{id}/consumer")]
public sealed class ConsumerController : ControllerBase
{
    private readonly KafkaConsumerManager _manager;
    private readonly ILogger<ConsumerController> _log;

    public ConsumerController(KafkaConsumerManager manager, ILogger<ConsumerController> log)
    {
        _manager = manager;
        _log = log;
    }

    [HttpGet]
    public ActionResult<ConsumerStatusDto> Get(string id)
    {
        var s = _manager.GetStatus(id);
        return s is null ? NotFound() : Ok(s);
    }

    [HttpPost("play")]
    public async Task<ActionResult<ConsumerStatusDto>> Play(string id)
    {
        var s = await _manager.PlayAsync(id);
        if (s is null) return NotFound();
        _log.LogInformation("env {EnvId}: play → {State}", id, s.State);
        return Ok(s);
    }

    [HttpPost("pause")]
    public ActionResult<ConsumerStatusDto> Pause(string id)
    {
        var s = _manager.PauseAsync(id);
        if (s is null) return NotFound();
        _log.LogInformation("env {EnvId}: pause → {State}", id, s.State);
        return Ok(s);
    }

    [HttpPost("stop")]
    public async Task<ActionResult<ConsumerStatusDto>> Stop(string id)
    {
        var s = await _manager.ConsumerStopAsync(id);
        if (s is null) return NotFound();
        _log.LogInformation("env {EnvId}: stop → {State}", id, s.State);
        return Ok(s);
    }

    [HttpPost("reread")]
    public ActionResult<ConsumerStatusDto> Reread(string id)
    {
        var s = _manager.RereadAsync(id);
        if (s is null) return NotFound();
        _log.LogInformation("env {EnvId}: reread requested", id);
        return Ok(s);
    }
}
