using System.Text.Json;

namespace NotifHarness.Api.Domain;

// PRD §6.4 — parsed forms of the JSON columns on tbl_NotificationFrameworkMetaData.

public record SqlBlock(string Stmt, string[] Params);

// PRD §7.4.1 Form B/D — Guard is a JINT expression with context { RequestBody, JWT }.
public record GuardCondition(string Expr);

// InputMapping VALUES may be:
//   - a string expression (Form A/B/C/D)        → scalar param
//   - a nested {Stmt,Params} object             → embedded SqlBlock (seed data shows this for sql3 occasionally)
// We hold them as JsonElement and let InputMapStage sort out the dispatch.
public record InputMapping(Dictionary<string, JsonElement> Params);

public record SQLText(Dictionary<string, SqlBlock> Blocks);

public record OutputMapping(Dictionary<string, string> Refs);

public record ReceiverMapping(Dictionary<string, string> Refs);

// Bundle stored once in Redis under the "parsed" key, alongside the raw metadata row.
public record ParsedFramework(
    InputMapping InputMapping,
    SQLText SQLText,
    OutputMapping OutputMapping,
    ReceiverMapping ReceiverMapping,
    GuardCondition? Guard,
    string AppRoute);
