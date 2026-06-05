using System.Collections.Concurrent;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// Per-env bounded ring of recent messages (cap from Harness:MessageRingCapacity, default 500).
// Groups WorkflowEvents by MessageId into a MessageSummary.
// Backs GET /api/envs/{id}/messages?limit=50 (PRD §8 endpoint #9).
public sealed class MessageRing
{
    private readonly int _cap;
    private readonly ConcurrentDictionary<string, EnvBuffer> _byEnv = new();

    public MessageRing(IConfiguration cfg)
    {
        _cap = cfg.GetValue<int?>("Harness:MessageRingCapacity") ?? 500;
    }

    public void Append(string envId, WorkflowEvent ev)
    {
        var buf = _byEnv.GetOrAdd(envId, _ => new EnvBuffer(_cap));
        buf.Append(ev);
    }

    public IReadOnlyList<MessageSummary> Recent(string envId, int limit)
    {
        if (!_byEnv.TryGetValue(envId, out var buf)) return Array.Empty<MessageSummary>();
        var clamped = Math.Clamp(limit, 1, _cap);
        return buf.Recent(clamped);
    }

    public void RemoveEnv(string envId) => _byEnv.TryRemove(envId, out _);

    private sealed class EnvBuffer
    {
        private readonly int _cap;
        private readonly object _gate = new();
        // Insertion order of message ids (oldest at head).
        private readonly LinkedList<Guid> _order = new();
        private readonly Dictionary<Guid, MessageSummary> _byId = new();

        public EnvBuffer(int cap) => _cap = cap;

        public void Append(WorkflowEvent ev)
        {
            lock (_gate)
            {
                if (!_byId.TryGetValue(ev.MessageId, out var summary))
                {
                    summary = new MessageSummary
                    {
                        MessageId = ev.MessageId,
                        EnvId = ev.EnvId,
                        ReceivedAt = ev.StartedAt,
                        FinalStatus = ev.Status,
                        Events = new List<WorkflowEvent>(12),
                    };
                    _byId[ev.MessageId] = summary;
                    _order.AddLast(ev.MessageId);

                    while (_order.Count > _cap)
                    {
                        var first = _order.First!;
                        _order.RemoveFirst();
                        _byId.Remove(first.Value);
                    }
                }
                summary.Events.Add(ev);
                summary.FinalStatus = ev.Status;          // last write wins
                summary.TotalDurationMs = summary.Events.Sum(e => e.DurationMs);
                if (ev.Stage == "received") summary.Key = (ev.Input as dynamic)?.key as string;
            }
        }

        public IReadOnlyList<MessageSummary> Recent(int limit)
        {
            lock (_gate)
            {
                // newest first
                return _order.Reverse().Take(limit).Select(id => _byId[id]).ToList();
            }
        }
    }
}

public sealed class MessageSummary
{
    public Guid MessageId { get; init; }
    public string EnvId { get; init; } = "";
    public DateTimeOffset ReceivedAt { get; init; }
    public StageStatus FinalStatus { get; set; }
    public string? Key { get; set; }
    public long TotalDurationMs { get; set; }
    public List<WorkflowEvent> Events { get; init; } = new();
}
