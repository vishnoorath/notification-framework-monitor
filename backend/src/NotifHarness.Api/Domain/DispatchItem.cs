namespace NotifHarness.Api.Domain;

// PRD §7.4 stage 9 output — one item per matching (LangCode, TransmissionType).
// PushNotifHeader/Body are RAW TEMPLATES (no [{eval,then}] expansion — PRD-gaps row 14).
public record DispatchItem(
    string LangCode,
    string TransmissionType,
    string? Msg91TemplateId,
    string? PushNotifHeader,
    string? PushNotifBody,
    string Route);
