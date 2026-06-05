namespace NotifHarness.Api.Domain;

// Raw row from tbl_NotificationFrameworkMetaData.
// Schema: KafkaMetadataListner/sql/001_Create_tbl_NotificationFrameworkMetaData.sql:30-45
public record NotificationFrameworkMetaData(
    long NotificationFrameworkMetaDataId,   // BIGINT IDENTITY PK
    string UrlPath,                         // VARCHAR(1024) NOT NULL
    string SourceApplication,               // VARCHAR(128)  NOT NULL
    string? GuardConditionJson,             // VARCHAR(MAX)  NULL — JSON: { "expr": "..." }
    string InputMappingJson,                // VARCHAR(MAX)  NOT NULL — JSON map
    string SQLTextJson,                     // VARCHAR(MAX)  NOT NULL — JSON: { "sql1":{Stmt,Params}, ... }
    string SQLClass,                        // VARCHAR(4)    NOT NULL — observed "TEXT"; ignored at runtime (PRD §6.1)
    string OutputMappingJson,               // VARCHAR(MAX)  NOT NULL — JSON map of expressions
    string ReceiverMappingJson,             // VARCHAR(MAX)  NOT NULL — JSON map of expressions
    string AppRoute,                        // VARCHAR(512)  NOT NULL — template, e.g. "/app-view-heat/#batchGuid#"
    bool IsActive);                         // BIT NOT NULL DEFAULT 1

// Raw row from tbl_MessageLangVariant.
// Schema: KafkaMetadataListner/sql/001_Create_tbl_NotificationFrameworkMetaData.sql:49-63
// PushNotifHeader/Body are RAW STRINGS (templates). The listener's [{eval,then}] expansion
// is NOT ported to the harness (PRD-gaps row 14 — listener-only).
public record MessageLangVariant(
    long MessageLangVariantId,                  // BIGINT IDENTITY PK
    long NotificationFrameworkMetaDataId,       // BIGINT FK
    string LangCode,                            // VARCHAR(2)
    string TransmissionType,                    // VARCHAR(4) — "P" / "S"
    string? Msg91TemplateId,                    // VARCHAR(48)  NULL
    string? PushNotifHeader,                    // VARCHAR(256) NULL — raw template
    string? PushNotifBody,                      // VARCHAR(1024) NULL — raw template
    bool IsActive);                             // BIT NOT NULL DEFAULT 1
