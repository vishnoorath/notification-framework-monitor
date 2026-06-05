using System.Globalization;
using Microsoft.Data.Sqlite;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Config;

// SQLite-backed persistence for EnvConfig rows.
// Stores the full record (including the SQL password) on disk in plaintext —
// this is a dev/test harness, never run it on a multi-tenant host.
//
// Why no EF Core: one table, three operations, no migrations expected.
// Microsoft.Data.Sqlite + raw SQL keeps the build slim and matches the WPF editor
// in KafkaMetadataListner/NotificationConfigEditor.
public sealed class EnvRepository
{
    private readonly string _connectionString;
    private readonly ILogger<EnvRepository> _log;

    public EnvRepository(IConfiguration cfg, ILogger<EnvRepository> log)
    {
        _log = log;
        var path = cfg["Harness:Sqlite:Path"];
        if (string.IsNullOrWhiteSpace(path))
        {
            path = "notif-harness.db";
        }
        // Resolve relative to CWD so config like "notif-harness.db" maps to the run dir,
        // while absolute paths like "/data/notif-harness.db" (docker) are honoured as-is.
        var fullPath = Path.GetFullPath(path);
        var dir = Path.GetDirectoryName(fullPath);
        if (!string.IsNullOrEmpty(dir)) Directory.CreateDirectory(dir);

        _connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = fullPath,
            Mode = SqliteOpenMode.ReadWriteCreate,
            Cache = SqliteCacheMode.Shared,
            Pooling = true,
        }.ToString();

        Initialize();
        _log.LogInformation("EnvRepository ready at {Path}", fullPath);
    }

    private void Initialize()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
            CREATE TABLE IF NOT EXISTS envs (
                env_id                TEXT    PRIMARY KEY NOT NULL,
                name                  TEXT,
                kafka_broker_host     TEXT    NOT NULL,
                kafka_port            INTEGER NOT NULL,
                kafka_topic           TEXT    NOT NULL,
                kafka_offset_reset    TEXT    NOT NULL,
                kafka_consumer_group  TEXT,
                sql_server            TEXT    NOT NULL,
                sql_database          TEXT    NOT NULL,
                sql_auth              TEXT    NOT NULL,
                sql_username          TEXT,
                sql_password          TEXT,
                sql_trust_server_cert INTEGER NOT NULL,
                created_at            TEXT    NOT NULL
            );";
        cmd.ExecuteNonQuery();
    }

    public IReadOnlyList<EnvConfig> LoadAll()
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
            SELECT env_id, name, kafka_broker_host, kafka_port, kafka_topic,
                   kafka_offset_reset, kafka_consumer_group,
                   sql_server, sql_database, sql_auth, sql_username, sql_password,
                   sql_trust_server_cert, created_at
            FROM envs
            ORDER BY created_at ASC";
        using var r = cmd.ExecuteReader();
        var rows = new List<EnvConfig>();
        while (r.Read())
        {
            rows.Add(new EnvConfig(
                EnvId: r.GetString(0),
                Name: r.IsDBNull(1) ? null : r.GetString(1),
                Kafka: new KafkaConfig(
                    BrokerHost: r.GetString(2),
                    Port: r.GetInt32(3),
                    Topic: r.GetString(4),
                    OffsetReset: ParseEnum<OffsetReset>(r.GetString(5)),
                    ConsumerGroup: r.IsDBNull(6) ? null : r.GetString(6)),
                Sql: new SqlConfig(
                    Server: r.GetString(7),
                    Database: r.GetString(8),
                    Auth: ParseEnum<SqlAuthMode>(r.GetString(9)),
                    Username: r.IsDBNull(10) ? null : r.GetString(10),
                    Password: r.IsDBNull(11) ? null : r.GetString(11),
                    TrustServerCert: r.GetInt32(12) != 0),
                CreatedAt: DateTimeOffset.Parse(r.GetString(13), CultureInfo.InvariantCulture)));
        }
        return rows;
    }

    public void Insert(EnvConfig env)
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
            INSERT INTO envs (
                env_id, name, kafka_broker_host, kafka_port, kafka_topic,
                kafka_offset_reset, kafka_consumer_group,
                sql_server, sql_database, sql_auth, sql_username, sql_password,
                sql_trust_server_cert, created_at
            ) VALUES (
                $envId, $name, $brokerHost, $port, $topic,
                $offsetReset, $consumerGroup,
                $server, $database, $auth, $username, $password,
                $trustCert, $createdAt
            );";
        cmd.Parameters.AddWithValue("$envId",          env.EnvId);
        cmd.Parameters.AddWithValue("$name",           (object?)env.Name ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$brokerHost",     env.Kafka.BrokerHost);
        cmd.Parameters.AddWithValue("$port",           env.Kafka.Port);
        cmd.Parameters.AddWithValue("$topic",          env.Kafka.Topic);
        cmd.Parameters.AddWithValue("$offsetReset",    env.Kafka.OffsetReset.ToString());
        cmd.Parameters.AddWithValue("$consumerGroup",  (object?)env.Kafka.ConsumerGroup ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$server",         env.Sql.Server);
        cmd.Parameters.AddWithValue("$database",       env.Sql.Database);
        cmd.Parameters.AddWithValue("$auth",           env.Sql.Auth.ToString());
        cmd.Parameters.AddWithValue("$username",       (object?)env.Sql.Username ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$password",       (object?)env.Sql.Password ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$trustCert",      env.Sql.TrustServerCert ? 1 : 0);
        cmd.Parameters.AddWithValue("$createdAt",      env.CreatedAt.ToString("O", CultureInfo.InvariantCulture));
        cmd.ExecuteNonQuery();
    }

    public bool Delete(string envId)
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "DELETE FROM envs WHERE env_id = $envId";
        cmd.Parameters.AddWithValue("$envId", envId);
        return cmd.ExecuteNonQuery() > 0;
    }

    public bool Update(EnvConfig env)
    {
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
            UPDATE envs SET
                name                  = $name,
                kafka_broker_host     = $brokerHost,
                kafka_port            = $port,
                kafka_topic           = $topic,
                kafka_offset_reset    = $offsetReset,
                kafka_consumer_group  = $consumerGroup,
                sql_server            = $server,
                sql_database          = $database,
                sql_auth              = $auth,
                sql_username          = $username,
                sql_password          = $password,
                sql_trust_server_cert = $trustCert
            WHERE env_id = $envId;";
        cmd.Parameters.AddWithValue("$envId",          env.EnvId);
        cmd.Parameters.AddWithValue("$name",           (object?)env.Name ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$brokerHost",     env.Kafka.BrokerHost);
        cmd.Parameters.AddWithValue("$port",           env.Kafka.Port);
        cmd.Parameters.AddWithValue("$topic",          env.Kafka.Topic);
        cmd.Parameters.AddWithValue("$offsetReset",    env.Kafka.OffsetReset.ToString());
        cmd.Parameters.AddWithValue("$consumerGroup",  (object?)env.Kafka.ConsumerGroup ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$server",         env.Sql.Server);
        cmd.Parameters.AddWithValue("$database",       env.Sql.Database);
        cmd.Parameters.AddWithValue("$auth",           env.Sql.Auth.ToString());
        cmd.Parameters.AddWithValue("$username",       (object?)env.Sql.Username ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$password",       (object?)env.Sql.Password ?? DBNull.Value);
        cmd.Parameters.AddWithValue("$trustCert",      env.Sql.TrustServerCert ? 1 : 0);
        return cmd.ExecuteNonQuery() > 0;
    }

    private SqliteConnection Open()
    {
        var conn = new SqliteConnection(_connectionString);
        conn.Open();
        return conn;
    }

    private static T ParseEnum<T>(string value) where T : struct
    {
        // Enum.Parse is case-insensitive when ignoreCase=true — handles both
        // "Latest"/"latest"/"LATEST" without surprises across rows written by
        // different versions of the wire format.
        return Enum.Parse<T>(value, ignoreCase: true);
    }
}
