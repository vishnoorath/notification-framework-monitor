using Microsoft.Data.SqlClient;
using NotifHarness.Api.Domain;

namespace NotifHarness.Api.Services;

// Builds a Microsoft.Data.SqlClient connection string from a SqlConfig.
// Honours Windows vs SQL auth and the TrustServerCert flag (PRD §5.2).
// Named "Factory" (not "Builder") to avoid shadowing Microsoft.Data.SqlClient.SqlConnectionStringBuilder.
internal static class SqlConnectionStringFactory
{
    public static string Build(SqlConfig sql)
    {
        var b = new SqlConnectionStringBuilder
        {
            DataSource = sql.Server,
            InitialCatalog = sql.Database,
            TrustServerCertificate = sql.TrustServerCert,
            ConnectTimeout = 10,
            Encrypt = true,
        };
        if (sql.Auth == SqlAuthMode.Windows)
        {
            b.IntegratedSecurity = true;
        }
        else
        {
            b.UserID = sql.Username ?? "";
            b.Password = sql.Password ?? "";
        }
        return b.ConnectionString;
    }
}

