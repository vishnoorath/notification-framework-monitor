namespace NotifHarness.Api.Domain;

// PRD §7.6 — stage statuses streamed over SSE
public enum StageStatus
{
    Pending,
    Running,
    Ok,
    Fail,
    Skip,
    Warn,
}

// PRD §5.1 — Kafka offset reset
public enum OffsetReset
{
    Earliest,
    Latest,
}

// PRD §5.2 — SQL Server auth mode
public enum SqlAuthMode
{
    Windows,
    Sql,
}
