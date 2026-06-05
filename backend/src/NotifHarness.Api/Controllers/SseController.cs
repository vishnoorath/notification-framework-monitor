using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Mvc;
using NotifHarness.Api.Services;

namespace NotifHarness.Api.Controllers;

[ApiController]
public sealed class SseController : ControllerBase
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    // GET /api/sse/stream?envId={id} — PRD §8 endpoint #10 + §7.5
    [HttpGet("/api/sse/stream")]
    public async Task Stream(
        [FromQuery] string envId,
        [FromServices] SseBroadcaster sse,
        [FromServices] IConfiguration cfg,
        CancellationToken ct)
    {
        Response.Headers.ContentType = "text/event-stream";
        Response.Headers.CacheControl = "no-cache";
        Response.Headers.Connection = "keep-alive";
        Response.Headers["X-Accel-Buffering"] = "no";   // disable any reverse proxy buffering
        await Response.Body.FlushAsync(ct);

        var heartbeatInterval = TimeSpan.FromSeconds(cfg.GetValue<int?>("Harness:SseHeartbeatSeconds") ?? 15);

        // Heartbeat as a background loop; cancelled when the request token cancels.
        var heartbeatTask = Task.Run(async () =>
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    await Task.Delay(heartbeatInterval, ct);
                    var hb = $"event: heartbeat\ndata: {{\"ts\":\"{DateTimeOffset.UtcNow:O}\"}}\n\n";
                    await Response.WriteAsync(hb, ct);
                    await Response.Body.FlushAsync(ct);
                }
            }
            catch (OperationCanceledException) { /* expected on disconnect */ }
            catch (Exception)                  { /* client likely gone; main loop will exit */ }
        }, ct);

        try
        {
            await foreach (var ev in sse.Subscribe(envId, ct))
            {
                var json = JsonSerializer.Serialize(ev, JsonOpts);
                await Response.WriteAsync($"event: workflow\ndata: {json}\n\n", ct);
                await Response.Body.FlushAsync(ct);
            }
        }
        catch (OperationCanceledException) { /* client disconnected */ }
    }
}
