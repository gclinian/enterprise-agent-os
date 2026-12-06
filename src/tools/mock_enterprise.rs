//! `LocalMockToolProvider`: an in-process stand-in for the company's CRM, calendar,
//! mail and contract systems, pre-loaded with Taiwanese B2B demo data.
//!
//! State is real (meetings and drafts are persisted in memory and visible to later
//! calls), so the demo shows genuine cause and effect: after the approved write runs,
//! the booked slot disappears from `check_calendar`.

use std::sync::Arc;

use async_trait::async_trait;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::RwLock;

use super::base::{EnterpriseTool, ToolDefinition, ToolError, ToolProvider, ToolRiskLevel};

pub const QUERY_CRM_QUOTES: &str = "query_crm_quotes";
pub const CHECK_CALENDAR: &str = "check_calendar";
pub const CREATE_CALENDAR_MEETING: &str = "create_calendar_meeting";
pub const DRAFT_CLIENT_EMAIL: &str = "draft_client_email";
pub const QUERY_CONTRACT_TEMPLATES: &str = "query_contract_templates";

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CrmQuote {
    pub quote_id: String,
    pub client_name: String,
    pub period: String,
    pub amount_twd: u64,
    pub amount_display: String,
    pub contact: String,
    pub status: String,
    pub notes: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Meeting {
    pub meeting_id: String,
    pub employee_id: String,
    pub title: String,
    pub time_slot: String,
    pub attendees: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct EmailDraft {
    pub draft_id: String,
    pub recipient: String,
    pub subject: String,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContractTemplate {
    pub template_id: String,
    pub name: String,
    pub summary: String,
}

#[derive(Debug, Clone)]
pub struct MockEnterpriseState {
    pub quotes: Vec<CrmQuote>,
    /// Slots every employee starts with; booked meetings are subtracted per employee.
    pub open_slots: Vec<String>,
    pub meetings: Vec<Meeting>,
    pub email_drafts: Vec<EmailDraft>,
    pub contract_templates: Vec<ContractTemplate>,
    next_meeting_seq: u32,
    next_draft_seq: u32,
}

impl Default for MockEnterpriseState {
    fn default() -> Self {
        Self {
            quotes: vec![
                CrmQuote {
                    quote_id: "QT-2026-Q3-018".into(),
                    client_name: "大安科技".into(),
                    period: "Q3".into(),
                    amount_twd: 1_200_000,
                    amount_display: "120萬".into(),
                    contact: "李副總".into(),
                    status: "待客戶回覆".into(),
                    notes: Some("待確認 SLA 條款".into()),
                },
                CrmQuote {
                    quote_id: "QT-2026-Q3-021".into(),
                    client_name: "信義雲端".into(),
                    period: "Q3".into(),
                    amount_twd: 850_000,
                    amount_display: "85萬".into(),
                    contact: "張經理".into(),
                    status: "已送出報價".into(),
                    notes: None,
                },
            ],
            open_slots: vec!["下週三 14:00-15:00".into(), "下週三 16:00-17:00".into()],
            meetings: Vec::new(),
            email_drafts: Vec::new(),
            contract_templates: vec![
                ContractTemplate {
                    template_id: "CT-NDA-01".into(),
                    name: "保密協議（NDA）標準版".into(),
                    summary: "雙向保密，保密期間三年，適用於報價與技術交流階段。".into(),
                },
                ContractTemplate {
                    template_id: "CT-MSA-SLA-02".into(),
                    name: "主服務合約（MSA）含 SLA 附件".into(),
                    summary: "服務可用率 99.9%，違約金上限為月費 30%，含資料保護條款。".into(),
                },
            ],
            next_meeting_seq: 1001,
            next_draft_seq: 5001,
        }
    }
}

type SharedState = Arc<RwLock<MockEnterpriseState>>;

fn required_str<'a>(tool: &str, args: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ToolError::InvalidArguments {
            tool: tool.to_string(),
            reason: format!("`{key}` must be a non-empty string"),
        })
}

/// Accepts `["a", "b"]` or a single `"a、b"` string — LLMs produce both.
fn string_list(args: &Value, key: &str) -> Vec<String> {
    match args.get(key) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        Some(Value::String(text)) => text
            .split(['、', ',', '，'])
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// query_crm_quotes (ReadOnly)
// ---------------------------------------------------------------------------

struct QueryCrmQuotes {
    state: SharedState,
}

#[async_trait]
impl EnterpriseTool for QueryCrmQuotes {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: QUERY_CRM_QUOTES.into(),
            description: "查詢 CRM 中指定客戶的報價單（金額、聯絡人、狀態與備註）。".into(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "client_name": { "type": "string", "description": "客戶公司名稱，例如「大安科技」" }
                },
                "required": ["client_name"]
            }),
            risk_level: ToolRiskLevel::ReadOnly,
        }
    }

    async fn invoke(&self, args: Value) -> Result<Value, ToolError> {
        let client_name = required_str(QUERY_CRM_QUOTES, &args, "client_name")?;
        let state = self.state.read().await;
        let matches: Vec<&CrmQuote> = state
            .quotes
            .iter()
            .filter(|q| q.client_name.contains(client_name) || client_name.contains(&q.client_name))
            .collect();
        if matches.is_empty() {
            return Ok(json!({
                "client_name": client_name,
                "matches": [],
                "message": format!("CRM 查無「{client_name}」的報價紀錄"),
            }));
        }
        Ok(json!({ "client_name": client_name, "matches": matches }))
    }
}

// ---------------------------------------------------------------------------
// check_calendar (ReadOnly)
// ---------------------------------------------------------------------------

struct CheckCalendar {
    state: SharedState,
}

#[async_trait]
impl EnterpriseTool for CheckCalendar {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: CHECK_CALENDAR.into(),
            description: "查詢員工在指定日期範圍內可安排會議的空檔。".into(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "employee_id": { "type": "string", "description": "員工編號，例如 emp_ming" },
                    "date_range": { "type": "string", "description": "日期範圍，例如「下週」" }
                },
                "required": ["employee_id", "date_range"]
            }),
            risk_level: ToolRiskLevel::ReadOnly,
        }
    }

    async fn invoke(&self, args: Value) -> Result<Value, ToolError> {
        let employee_id = required_str(CHECK_CALENDAR, &args, "employee_id")?;
        let date_range = required_str(CHECK_CALENDAR, &args, "date_range")?;
        let state = self.state.read().await;
        let booked: Vec<&Meeting> = state
            .meetings
            .iter()
            .filter(|m| m.employee_id == employee_id)
            .collect();
        let available_slots: Vec<&String> = state
            .open_slots
            .iter()
            .filter(|slot| !booked.iter().any(|m| &m.time_slot == *slot))
            .collect();
        Ok(json!({
            "employee_id": employee_id,
            "date_range": date_range,
            "available_slots": available_slots,
            "booked_meetings": booked,
        }))
    }
}

// ---------------------------------------------------------------------------
// create_calendar_meeting (WriteRequiresApproval)
// ---------------------------------------------------------------------------

struct CreateCalendarMeeting {
    state: SharedState,
}

#[async_trait]
impl EnterpriseTool for CreateCalendarMeeting {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: CREATE_CALENDAR_MEETING.into(),
            description: "在員工行事曆建立會議並邀請與會者（寫入動作，需本人核准）。".into(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "employee_id": { "type": "string", "description": "會議主辦人的員工編號" },
                    "title": { "type": "string", "description": "會議主旨" },
                    "time_slot": { "type": "string", "description": "會議時段，須為 check_calendar 回傳的空檔" },
                    "attendees": { "type": "array", "items": { "type": "string" }, "description": "與會者姓名" }
                },
                "required": ["employee_id", "title", "time_slot", "attendees"]
            }),
            risk_level: ToolRiskLevel::WriteRequiresApproval,
        }
    }

    async fn invoke(&self, args: Value) -> Result<Value, ToolError> {
        let employee_id = required_str(CREATE_CALENDAR_MEETING, &args, "employee_id")?;
        let title = required_str(CREATE_CALENDAR_MEETING, &args, "title")?;
        let time_slot = required_str(CREATE_CALENDAR_MEETING, &args, "time_slot")?;
        let attendees = string_list(&args, "attendees");

        let mut state = self.state.write().await;
        if state
            .meetings
            .iter()
            .any(|m| m.employee_id == employee_id && m.time_slot == time_slot)
        {
            return Err(ToolError::Execution {
                tool: CREATE_CALENDAR_MEETING.into(),
                message: format!("時段「{time_slot}」已有其他會議"),
            });
        }
        let meeting = Meeting {
            meeting_id: format!("MTG-{}", state.next_meeting_seq),
            employee_id: employee_id.to_string(),
            title: title.to_string(),
            time_slot: time_slot.to_string(),
            attendees,
        };
        state.next_meeting_seq += 1;
        state.meetings.push(meeting.clone());
        Ok(json!({
            "meeting_id": meeting.meeting_id,
            "status": "confirmed",
            "title": meeting.title,
            "time_slot": meeting.time_slot,
            "attendees": meeting.attendees,
            "confirmation": format!(
                "已建立會議「{}」（{}），會議編號 {}",
                meeting.title, meeting.time_slot, meeting.meeting_id
            ),
        }))
    }
}

// ---------------------------------------------------------------------------
// draft_client_email (WriteRequiresApproval)
// ---------------------------------------------------------------------------

struct DraftClientEmail {
    state: SharedState,
}

#[async_trait]
impl EnterpriseTool for DraftClientEmail {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: DRAFT_CLIENT_EMAIL.into(),
            description: "在員工信箱建立一封給客戶的郵件草稿（寫入動作，需本人核准）。".into(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "recipient": { "type": "string", "description": "收件人" },
                    "subject": { "type": "string", "description": "郵件主旨" },
                    "body": { "type": "string", "description": "郵件內文" }
                },
                "required": ["recipient", "subject", "body"]
            }),
            risk_level: ToolRiskLevel::WriteRequiresApproval,
        }
    }

    async fn invoke(&self, args: Value) -> Result<Value, ToolError> {
        let recipient = required_str(DRAFT_CLIENT_EMAIL, &args, "recipient")?;
        let subject = required_str(DRAFT_CLIENT_EMAIL, &args, "subject")?;
        let body = required_str(DRAFT_CLIENT_EMAIL, &args, "body")?;

        let mut state = self.state.write().await;
        let draft = EmailDraft {
            draft_id: format!("DRAFT-{}", state.next_draft_seq),
            recipient: recipient.to_string(),
            subject: subject.to_string(),
            body: body.to_string(),
        };
        state.next_draft_seq += 1;
        state.email_drafts.push(draft.clone());
        Ok(json!({
            "draft_id": draft.draft_id,
            "status": "saved",
            "recipient": draft.recipient,
            "subject": draft.subject,
            "confirmation": format!("已儲存給「{}」的郵件草稿（{}）", draft.recipient, draft.draft_id),
        }))
    }
}

// ---------------------------------------------------------------------------
// query_contract_templates (ReadOnly) — the Legal department's tool
// ---------------------------------------------------------------------------

struct QueryContractTemplates {
    state: SharedState,
}

#[async_trait]
impl EnterpriseTool for QueryContractTemplates {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: QUERY_CONTRACT_TEMPLATES.into(),
            description: "查詢法務合約範本庫（可用關鍵字篩選，例如 NDA、SLA）。".into(),
            parameters_schema: json!({
                "type": "object",
                "properties": {
                    "keyword": { "type": "string", "description": "關鍵字；留空則列出全部範本" }
                },
                "required": []
            }),
            risk_level: ToolRiskLevel::ReadOnly,
        }
    }

    async fn invoke(&self, args: Value) -> Result<Value, ToolError> {
        let keyword = args
            .get("keyword")
            .and_then(Value::as_str)
            .map(|k| k.trim().to_lowercase())
            .unwrap_or_default();
        let state = self.state.read().await;
        let templates: Vec<&ContractTemplate> = state
            .contract_templates
            .iter()
            .filter(|t| {
                keyword.is_empty()
                    || t.name.to_lowercase().contains(&keyword)
                    || t.summary.to_lowercase().contains(&keyword)
            })
            .collect();
        Ok(json!({ "keyword": keyword, "templates": templates }))
    }
}

// ---------------------------------------------------------------------------
// Provider
// ---------------------------------------------------------------------------

pub struct LocalMockToolProvider {
    state: SharedState,
    tools: Vec<Arc<dyn EnterpriseTool>>,
}

impl LocalMockToolProvider {
    pub fn new() -> Self {
        Self::with_state(MockEnterpriseState::default())
    }

    pub fn with_state(state: MockEnterpriseState) -> Self {
        let state: SharedState = Arc::new(RwLock::new(state));
        let tools: Vec<Arc<dyn EnterpriseTool>> = vec![
            Arc::new(QueryCrmQuotes {
                state: Arc::clone(&state),
            }),
            Arc::new(CheckCalendar {
                state: Arc::clone(&state),
            }),
            Arc::new(CreateCalendarMeeting {
                state: Arc::clone(&state),
            }),
            Arc::new(DraftClientEmail {
                state: Arc::clone(&state),
            }),
            Arc::new(QueryContractTemplates {
                state: Arc::clone(&state),
            }),
        ];
        Self { state, tools }
    }

    /// Meetings persisted so far (used by tests and demos to prove a write happened).
    pub async fn meetings(&self) -> Vec<Meeting> {
        self.state.read().await.meetings.clone()
    }

    pub async fn email_drafts(&self) -> Vec<EmailDraft> {
        self.state.read().await.email_drafts.clone()
    }
}

impl Default for LocalMockToolProvider {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ToolProvider for LocalMockToolProvider {
    fn provider_name(&self) -> &str {
        "local-mock"
    }

    async fn list_tools(&self) -> Result<Vec<ToolDefinition>, ToolError> {
        Ok(self.tools.iter().map(|tool| tool.definition()).collect())
    }

    async fn call_tool(&self, name: &str, args: Value) -> Result<Value, ToolError> {
        let tool = self
            .tools
            .iter()
            .find(|tool| tool.definition().name == name)
            .ok_or_else(|| ToolError::UnknownTool(name.to_string()))?;
        tool.invoke(args).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn crm_returns_the_demo_quotes() {
        let provider = LocalMockToolProvider::new();
        let result = provider
            .call_tool(QUERY_CRM_QUOTES, json!({ "client_name": "大安科技" }))
            .await
            .expect("ok");
        let quote = &result["matches"][0];
        assert_eq!(quote["amount_display"], "120萬");
        assert_eq!(quote["contact"], "李副總");
        assert_eq!(quote["notes"], "待確認 SLA 條款");

        let result = provider
            .call_tool(
                QUERY_CRM_QUOTES,
                json!({ "client_name": "信義雲端股份有限公司" }),
            )
            .await
            .expect("ok");
        assert_eq!(result["matches"][0]["amount_twd"], 850_000);
        assert_eq!(result["matches"][0]["contact"], "張經理");

        let result = provider
            .call_tool(QUERY_CRM_QUOTES, json!({ "client_name": "不存在公司" }))
            .await
            .expect("ok");
        assert_eq!(result["matches"], json!([]));

        let error = provider.call_tool(QUERY_CRM_QUOTES, json!({})).await;
        assert!(matches!(error, Err(ToolError::InvalidArguments { .. })));
    }

    #[tokio::test]
    async fn booking_a_meeting_consumes_the_slot() {
        let provider = LocalMockToolProvider::new();
        let calendar_args = json!({ "employee_id": "emp_ming", "date_range": "下週" });
        let before = provider
            .call_tool(CHECK_CALENDAR, calendar_args.clone())
            .await
            .expect("ok");
        assert_eq!(
            before["available_slots"],
            json!(["下週三 14:00-15:00", "下週三 16:00-17:00"])
        );

        let meeting_args = json!({
            "employee_id": "emp_ming",
            "title": "Q3 報價確認",
            "time_slot": "下週三 14:00-15:00",
            "attendees": "李副總、王小明",
        });
        let created = provider
            .call_tool(CREATE_CALENDAR_MEETING, meeting_args.clone())
            .await
            .expect("ok");
        assert_eq!(created["meeting_id"], "MTG-1001");
        assert_eq!(created["attendees"], json!(["李副總", "王小明"]));
        assert_eq!(provider.meetings().await.len(), 1);

        let after = provider
            .call_tool(CHECK_CALENDAR, calendar_args)
            .await
            .expect("ok");
        assert_eq!(after["available_slots"], json!(["下週三 16:00-17:00"]));

        let conflict = provider
            .call_tool(CREATE_CALENDAR_MEETING, meeting_args)
            .await;
        assert!(matches!(conflict, Err(ToolError::Execution { .. })));
        assert_eq!(provider.meetings().await.len(), 1);
    }

    #[tokio::test]
    async fn drafts_and_templates() {
        let provider = LocalMockToolProvider::new();
        let saved = provider
            .call_tool(
                DRAFT_CLIENT_EMAIL,
                json!({ "recipient": "李副總", "subject": "會議邀請", "body": "您好…" }),
            )
            .await
            .expect("ok");
        assert_eq!(saved["draft_id"], "DRAFT-5001");
        assert_eq!(provider.email_drafts().await.len(), 1);

        let templates = provider
            .call_tool(QUERY_CONTRACT_TEMPLATES, json!({ "keyword": "sla" }))
            .await
            .expect("ok");
        assert_eq!(templates["templates"].as_array().map(Vec::len), Some(1));

        let unknown = provider.call_tool("drop_database", json!({})).await;
        assert!(matches!(unknown, Err(ToolError::UnknownTool(_))));
    }
}
