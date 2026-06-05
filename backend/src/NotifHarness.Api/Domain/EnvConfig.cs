namespace NotifHarness.Api.Domain;

// PRD §5.1 — Kafka config (UI-mutable, runtime)
public record KafkaConfig(
    string BrokerHost,
    int Port,
    string Topic,
    OffsetReset OffsetReset,
    string? ConsumerGroup);

// PRD §5.2 — SQL Server config (UI-mutable, runtime). Password is server-side only.
public record SqlConfig(
    string Server,
    string Database,
    SqlAuthMode Auth,
    string? Username,
    string? Password,
    bool TrustServerCert);

// Full env config — the password lives here but is NEVER returned by any GET endpoint.
public record EnvConfig(
    string EnvId,
    string? Name,
    KafkaConfig Kafka,
    SqlConfig Sql,
    DateTimeOffset CreatedAt);

// PRD §8 — API-surface variant with password stripped.
public record SqlConfigSanitized(
    string Server,
    string Database,
    SqlAuthMode Auth,
    string? Username,
    bool TrustServerCert);

public record EnvConfigSanitized(
    string EnvId,
    string? Name,
    KafkaConfig Kafka,
    SqlConfigSanitized Sql,
    DateTimeOffset CreatedAt);

public static class EnvConfigExtensions
{
    public static EnvConfigSanitized Sanitize(this EnvConfig e) =>
        new(
            e.EnvId,
            e.Name,
            e.Kafka,
            new SqlConfigSanitized(e.Sql.Server, e.Sql.Database, e.Sql.Auth, e.Sql.Username, e.Sql.TrustServerCert),
            e.CreatedAt);
}
