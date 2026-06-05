using System.Collections.Concurrent;
using System.Threading.Channels;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// Per-env fan-out of WorkflowEvents over SSE.
// Subscribers each get a bounded Channel (cap 500, DropOldest) to absorb slow clients.
public sealed class SseBroadcaster
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, Subscriber>> _byEnv = new();
    private readonly ILogger<SseBroadcaster> _log;

    public SseBroadcaster(ILogger<SseBroadcaster> log)
    {
        _log = log;
    }

    public void Publish(string envId, WorkflowEvent ev)
    {
        if (!_byEnv.TryGetValue(envId, out var subs)) return;
        foreach (var sub in subs.Values)
        {
            sub.Channel.Writer.TryWrite(ev);
        }
    }

    public async IAsyncEnumerable<WorkflowEvent> Subscribe(
        string envId,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var sub = new Subscriber();
        var subs = _byEnv.GetOrAdd(envId, _ => new ConcurrentDictionary<Guid, Subscriber>());
        subs[sub.Id] = sub;
        _log.LogInformation("SSE subscriber {SubId} attached to env {EnvId} ({Total} total)", sub.Id, envId, subs.Count);

        try
        {
            await foreach (var ev in sub.Channel.Reader.ReadAllAsync(ct))
            {
                yield return ev;
            }
        }
        finally
        {
            subs.TryRemove(sub.Id, out _);
            sub.Channel.Writer.TryComplete();
            _log.LogInformation("SSE subscriber {SubId} detached from env {EnvId} ({Total} remaining)", sub.Id, envId, subs.Count);
        }
    }

    private sealed class Subscriber
    {
        public Guid Id { get; } = Guid.NewGuid();
        public Channel<WorkflowEvent> Channel { get; } = System.Threading.Channels.Channel.CreateBounded<WorkflowEvent>(
            new BoundedChannelOptions(capacity: 500)
            {
                FullMode = BoundedChannelFullMode.DropOldest,   // slow clients get latest, not history
                SingleReader = true,
                SingleWriter = false,
            });
    }
}
