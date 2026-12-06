//! End-to-end tests of the whole pipeline with a deterministic `MockLlmClient`, the
//! simulator channel and an in-memory SQLite database. No internet, no API keys.
//!
//! What runs for real: the workflow engine, both agents, the tool registry (with its
//! permission / HITL / audit invariants), the mock enterprise backend, SQLite, the
//! channel hub, the Flex templates, and — in the HTTP tests — the Axum router. The
//! channel tests at the end additionally run the real LINE adapter against a local
//! stand-in for the LINE API, next to a second, made-up messaging platform.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use axum::{routing, Json, Router};
use serde_json::{json, Value};
use tower::ServiceExt;

use enterprise_agent_os::agents::{AgentError, EventOutcome, WorkflowError};
use enterprise_agent_os::channels::{
    ChannelError, ChannelRegistration, FeedMessage, FeedMessageKind, LineChannelAdapter,
    MessagingChannel, OutboundCard, WebhookOutcome, WebhookReceiver, WebhookReply,
};
use enterprise_agent_os::config::AppConfig;
use enterprise_agent_os::core::db;
use enterprise_agent_os::core::org::{YamlOrgDirectory, DEFAULT_ORG_DIRECTORY_YAML};
use enterprise_agent_os::core::schemas::{
    ApprovalDecision, AuditRecord, ChannelAddress, ChannelId, EventPayload, NormalizedEvent,
    TaskContract, TaskStatus,
};
use enterprise_agent_os::llm::{
    ChatMessage, ChatRole, LlmClient, LlmError, LlmResponse, LlmToolCall, LlmToolSpec,
    OfflineDemoLlmClient,
};
use enterprise_agent_os::tools::mock_enterprise::LocalMockToolProvider;
use enterprise_agent_os::tools::{ToolError, ToolExecutionContext};
use enterprise_agent_os::web::{AppState, LlmMode};
use enterprise_agent_os::{build_app, build_state, AppDependencies};

const SUPERVISOR_MODEL: &str = "mock-supervisor";
const STAFF_MODEL: &str = "mock-staff";

// The demo roster's ids on the simulator channel.
const BOSS: &str = "sim_boss";
const MING: &str = "sim_ming";
const LIN: &str = "sim_lin";

/// The address of a simulator persona.
fn sim(user_id: &str) -> ChannelAddress {
    ChannelAddress::new("simulator", user_id)
}

const INSTRUCTION: &str = "請小明跟大安科技的李副總確認 Q3 報價，並約下週開會討論 SLA 條款";
const ACK_TEXT: &str = "已將任務派發給王小明的助理，待對方確認細節後立即回報。";

// ---------------------------------------------------------------------------
// Deterministic mock LLM
// ---------------------------------------------------------------------------

/// How the "staff" model behaves during the Personal Agent's prep loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StaffScript {
    /// Reads CRM + calendar, then proposes a meeting built from what the tools returned.
    Diligent,
    /// Also tries to call the write tool directly during prep (must be blocked).
    AttemptsWriteDuringPrep,
    /// Calls a tool outside the employee's allow-list and proposes forbidden actions.
    Overstepping,
    /// Keeps calling tools forever and never answers.
    NeverFinishes,
    /// First replies in prose, then (after the corrective turn) with valid JSON.
    ChattyThenCorrect,
}

#[derive(Debug, Clone)]
struct RecordedCall {
    model: String,
    json_mode: bool,
    offered_tools: Vec<String>,
}

struct MockLlmClient {
    staff_script: StaffScript,
    fail_report: bool,
    calls: Mutex<Vec<RecordedCall>>,
    transcriptions: Mutex<Vec<(usize, String)>>,
}

impl MockLlmClient {
    fn new(staff_script: StaffScript) -> Self {
        Self {
            staff_script,
            fail_report: false,
            calls: Mutex::new(Vec::new()),
            transcriptions: Mutex::new(Vec::new()),
        }
    }

    fn failing_report(mut self) -> Self {
        self.fail_report = true;
        self
    }

    fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().expect("lock").clone()
    }

    fn calls_to(&self, model: &str) -> Vec<RecordedCall> {
        self.calls()
            .into_iter()
            .filter(|c| c.model == model)
            .collect()
    }
}

fn text(content: impl Into<String>) -> LlmResponse {
    LlmResponse {
        content: Some(content.into()),
        tool_calls: Vec::new(),
        finish_reason: Some("stop".into()),
    }
}

fn tool_calls(calls: Vec<(&str, Value)>) -> LlmResponse {
    LlmResponse {
        content: None,
        tool_calls: calls
            .into_iter()
            .enumerate()
            .map(|(index, (name, arguments))| LlmToolCall {
                id: format!("call_{index}"),
                name: name.to_string(),
                arguments,
                extra_content: None,
            })
            .collect(),
        finish_reason: Some("tool_calls".into()),
    }
}

fn meeting_arguments(slot: &str) -> Value {
    json!({
        "employee_id": "emp_ming",
        "title": "與大安科技李副總確認 Q3 報價與 SLA 條款",
        "time_slot": slot,
        "attendees": ["李副總", "王小明"],
    })
}

/// The tool observations the model has seen so far, decoded.
fn observations(messages: &[ChatMessage]) -> Vec<Value> {
    messages
        .iter()
        .filter(|m| m.role == ChatRole::Tool)
        .filter_map(|m| m.content.as_deref())
        .filter_map(|content| serde_json::from_str(content).ok())
        .collect()
}

impl MockLlmClient {
    /// Names 小明 / 美玲 when the instruction does; otherwise returns a name that is not
    /// in the directory ("大家" for group instructions), which is how a real model
    /// behaves when it guesses wrong and what exercises the Supervisor's fallbacks.
    fn supervisor_intent(instruction: &str) -> LlmResponse {
        let assignee_name = if instruction.contains("大家") {
            "大家"
        } else {
            ["小明", "美玲", "staff_b"]
                .into_iter()
                .find(|name| instruction.contains(name))
                .unwrap_or("某位不存在的同事")
        };
        text(
            json!({
                "assignee_id": null,
                "assignee_name": assignee_name,
                "objective": instruction.trim_start_matches("請小明").trim_start_matches("請美玲"),
            })
            .to_string(),
        )
    }

    fn staff_turn(&self, messages: &[ChatMessage]) -> LlmResponse {
        let seen = observations(messages);
        match self.staff_script {
            StaffScript::Diligent => {
                if seen.is_empty() {
                    return tool_calls(vec![
                        ("query_crm_quotes", json!({ "client_name": "大安科技" })),
                        (
                            "check_calendar",
                            json!({ "employee_id": "emp_ming", "date_range": "下週" }),
                        ),
                    ]);
                }
                // Build the answer from what the tools actually returned, proving the
                // read results flow back into the model.
                let quote = seen
                    .iter()
                    .find_map(|o| o["matches"].get(0).cloned())
                    .unwrap_or(Value::Null);
                let slot = seen
                    .iter()
                    .find_map(|o| o["available_slots"][0].as_str())
                    .unwrap_or("（無空檔）")
                    .to_string();
                text(
                    json!({
                        "prep_findings": [
                            format!(
                                "大安科技 Q3 報價 {}，聯絡人{}，備註：{}",
                                quote["amount_display"].as_str().unwrap_or("?"),
                                quote["contact"].as_str().unwrap_or("?"),
                                quote["notes"].as_str().unwrap_or("?"),
                            ),
                            format!("王小明最近的空檔：{slot}"),
                        ],
                        "proposed_actions": [{
                            "tool_name": "create_calendar_meeting",
                            "arguments": meeting_arguments(&slot),
                            "human_summary": format!("建立會議「與大安科技李副總確認 Q3 報價與 SLA 條款」（{slot}）"),
                        }],
                    })
                    .to_string(),
                )
            }
            StaffScript::AttemptsWriteDuringPrep => {
                if seen.is_empty() {
                    return tool_calls(vec![
                        ("query_crm_quotes", json!({ "client_name": "大安科技" })),
                        (
                            "create_calendar_meeting",
                            meeting_arguments("下週三 14:00-15:00"),
                        ),
                    ]);
                }
                text(
                    json!({
                        "prep_findings": ["已查到報價；直接建立會議被系統擋下，改為提案"],
                        "proposed_actions": [{
                            "tool_name": "create_calendar_meeting",
                            "arguments": meeting_arguments("下週三 14:00-15:00"),
                            "human_summary": "建立會議（下週三 14:00-15:00）",
                        }],
                    })
                    .to_string(),
                )
            }
            StaffScript::Overstepping => {
                if seen.is_empty() {
                    return tool_calls(vec![
                        ("query_crm_quotes", json!({ "client_name": "大安科技" })),
                        ("query_contract_templates", json!({ "keyword": "SLA" })),
                    ]);
                }
                text(
                    json!({
                        "prep_findings": ["無權限查詢 CRM 報價", "已找到含 SLA 附件的合約範本"],
                        "proposed_actions": [
                            { "tool_name": "create_calendar_meeting",
                              "arguments": meeting_arguments("下週三 14:00-15:00"),
                              "human_summary": "建立會議" },
                            { "tool_name": "query_contract_templates",
                              "arguments": { "keyword": "SLA" },
                              "human_summary": "唯讀工具不該出現在待核准動作" },
                            { "tool_name": "wire_money", "arguments": {}, "human_summary": "不存在的工具" },
                        ],
                    })
                    .to_string(),
                )
            }
            StaffScript::NeverFinishes => tool_calls(vec![(
                "check_calendar",
                json!({ "employee_id": "emp_ming", "date_range": "下週" }),
            )]),
            StaffScript::ChattyThenCorrect => {
                let already_replied = messages.iter().any(|m| m.role == ChatRole::Assistant);
                if already_replied {
                    text(r#"{"prep_findings": "- 任務不需要查詢任何系統", "proposed_actions": []}"#)
                } else {
                    text("好的，我看過了，這個任務不需要查資料。")
                }
            }
        }
    }
}

#[async_trait]
impl LlmClient for MockLlmClient {
    async fn chat_completion(
        &self,
        model: &str,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Result<LlmResponse, LlmError> {
        self.calls.lock().expect("lock").push(RecordedCall {
            model: model.to_string(),
            json_mode,
            offered_tools: tools.iter().map(|t| t.name.clone()).collect(),
        });
        let last_user = messages
            .iter()
            .rev()
            .find(|m| m.role == ChatRole::User)
            .and_then(|m| m.content.as_deref())
            .unwrap_or("");

        match (model, json_mode) {
            (SUPERVISOR_MODEL, true) => Ok(Self::supervisor_intent(last_user)),
            (SUPERVISOR_MODEL, false) if self.fail_report => Err(LlmError::Api {
                status: 503,
                body: "overloaded".into(),
            }),
            (SUPERVISOR_MODEL, false) => {
                let context: Value = serde_json::from_str(last_user).unwrap_or(Value::Null);
                Ok(text(match context["status"].as_str() {
                    Some("Completed") => {
                        "王小明已與大安科技李副總排定下週三會議，Q3 報價 120 萬，待確認 SLA 條款。"
                    }
                    Some("Rejected") => "王小明已退回此任務，未建立任何會議。",
                    _ => "任務未完成。",
                }))
            }
            (STAFF_MODEL, _) => Ok(self.staff_turn(messages)),
            (other, _) => Err(LlmError::Malformed(format!("unexpected model `{other}`"))),
        }
    }

    async fn transcribe_audio(
        &self,
        audio_bytes: Vec<u8>,
        filename: &str,
    ) -> Result<String, LlmError> {
        self.transcriptions
            .lock()
            .expect("lock")
            .push((audio_bytes.len(), filename.to_string()));
        Ok(format!("  {INSTRUCTION}  "))
    }
}

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

struct Harness {
    state: AppState,
    config: AppConfig,
    mock_tools: Arc<LocalMockToolProvider>,
}

fn test_config(database_url: &str, extra: &[(&str, &str)]) -> AppConfig {
    let mut pairs = vec![
        ("DATABASE_URL", database_url),
        ("SUPERVISOR_MODEL", SUPERVISOR_MODEL),
        ("STAFF_MODEL", STAFF_MODEL),
        ("STT_MODEL", "mock-stt"),
    ];
    pairs.extend_from_slice(extra);
    AppConfig::from_lookup(|key| {
        pairs
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    })
    .expect("valid test config")
}

impl Harness {
    async fn new(llm: Arc<dyn LlmClient>) -> Self {
        Self::build(test_config("sqlite::memory:", &[]), llm).await
    }

    async fn scripted(script: StaffScript) -> (Self, Arc<MockLlmClient>) {
        let llm = Arc::new(MockLlmClient::new(script));
        (Self::new(llm.clone()).await, llm)
    }

    async fn build(config: AppConfig, llm: Arc<dyn LlmClient>) -> Self {
        Self::build_with_org(config, llm, DEFAULT_ORG_DIRECTORY_YAML).await
    }

    async fn build_with_org(config: AppConfig, llm: Arc<dyn LlmClient>, org_yaml: &str) -> Self {
        Self::build_with_channels(config, llm, org_yaml, &[], Vec::new()).await
    }

    /// `org_env` stands in for the process environment when the roster's
    /// `${VAR:-default}` placeholders are expanded (hermetic: whatever the developer's
    /// shell exports is ignored). `channels` are the external channel adapters; none
    /// means Simulator Mode.
    async fn build_with_channels(
        config: AppConfig,
        llm: Arc<dyn LlmClient>,
        org_yaml: &str,
        org_env: &[(&str, &str)],
        channels: Vec<ChannelRegistration>,
    ) -> Self {
        let pool = db::connect(&config.database_url).await.expect("database");
        let org = YamlOrgDirectory::from_yaml_str_with_env(org_yaml, |key| {
            org_env
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| v.to_string())
        })
        .expect("valid roster");
        let mock_tools = Arc::new(LocalMockToolProvider::new());
        let state = build_state(AppDependencies {
            config: config.clone(),
            pool,
            org: Arc::new(org),
            llm,
            llm_mode: LlmMode::Live,
            tool_providers: vec![mock_tools.clone()],
            channels,
        })
        .await
        .expect("state");
        Self {
            state,
            config,
            mock_tools,
        }
    }

    fn app(&self) -> Router {
        build_app(self.state.clone(), &self.config)
    }

    async fn send(&self, event: NormalizedEvent) -> Result<EventOutcome, WorkflowError> {
        self.state.engine.handle_incoming_event(event).await
    }

    /// Boss text → the task parked in `AwaitingApproval`.
    async fn dispatch(&self, instruction: &str) -> String {
        match self
            .send(NormalizedEvent::text(sim(BOSS), instruction))
            .await
        {
            Ok(EventOutcome::AwaitingApproval { task_id }) => task_id,
            other => panic!("expected AwaitingApproval, got {other:?}"),
        }
    }

    async fn decide(
        &self,
        sender: &str,
        decision: ApprovalDecision,
        task_id: &str,
    ) -> Result<EventOutcome, WorkflowError> {
        self.send(NormalizedEvent::decision(
            sim(sender),
            decision,
            task_id,
            None,
        ))
        .await
    }

    async fn task(&self, task_id: &str) -> TaskContract {
        self.state
            .tasks
            .get(task_id)
            .await
            .expect("db")
            .expect("task exists")
    }

    async fn all_tasks(&self) -> Vec<TaskContract> {
        self.state.tasks.list_recent(100).await.expect("db")
    }

    async fn trail(&self, task_id: &str) -> Vec<AuditRecord> {
        self.state.audit.for_task(task_id).await.expect("audit")
    }

    async fn all_audit(&self) -> Vec<AuditRecord> {
        self.state.audit.recent(500).await.expect("audit")
    }

    /// What the bot sent to a simulator persona.
    async fn outbound(&self, user_id: &str) -> Vec<FeedMessage> {
        self.state.feed.outbound_for(&sim(user_id)).await
    }

    async fn outbound_texts(&self, user_id: &str) -> Vec<String> {
        self.outbound(user_id)
            .await
            .into_iter()
            .filter_map(|m| m.text)
            .collect()
    }

    async fn cards(&self, user_id: &str) -> Vec<Value> {
        self.outbound(user_id)
            .await
            .into_iter()
            .filter(|m| m.kind == FeedMessageKind::Card)
            .filter_map(|m| m.flex)
            .collect()
    }
}

fn action_types(trail: &[AuditRecord]) -> Vec<&str> {
    trail.iter().map(|r| r.action_type.as_str()).collect()
}

fn detail(record: &AuditRecord) -> Value {
    serde_json::from_str(&record.detail_json).expect("detail_json is JSON")
}

/// All text nodes of a Flex bubble, flattened.
fn flex_texts(node: &Value) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(node: &Value, out: &mut Vec<String>) {
        match node {
            Value::Object(map) => {
                if map.get("type").and_then(Value::as_str) == Some("text") {
                    if let Some(text) = map.get("text").and_then(Value::as_str) {
                        out.push(text.to_string());
                    }
                }
                map.values().for_each(|v| walk(v, out));
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    walk(node, &mut out);
    out
}

/// Postback payloads of every button in a Flex bubble.
fn flex_postbacks(node: &Value) -> Vec<String> {
    let mut out = Vec::new();
    fn walk(node: &Value, out: &mut Vec<String>) {
        match node {
            Value::Object(map) => {
                if map.get("type").and_then(Value::as_str) == Some("postback") {
                    if let Some(data) = map.get("data").and_then(Value::as_str) {
                        out.push(data.to_string());
                    }
                }
                map.values().for_each(|v| walk(v, out));
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, out)),
            _ => {}
        }
    }
    walk(node, &mut out);
    out
}

// ---------------------------------------------------------------------------
// Happy path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn happy_path_dispatch_prep_approve_execute_report() {
    let (h, llm) = Harness::scripted(StaffScript::Diligent).await;

    // --- Boss text -> Supervisor dispatches -> Personal Agent preps -> suspended ---
    let task_id = h.dispatch(INSTRUCTION).await;

    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::AwaitingApproval);
    assert_eq!(task.requester_id, "emp_boss");
    assert_eq!(task.assignee_id, "emp_ming");
    assert!(task.objective.contains("大安科技"));
    let findings = task.prep_findings.clone().expect("prep findings persisted");
    assert!(
        findings.contains("120萬"),
        "CRM data reached the findings: {findings}"
    );
    assert!(findings.contains("李副總") && findings.contains("待確認 SLA 條款"));
    assert!(
        findings.contains("下週三 14:00-15:00"),
        "calendar data reached the findings"
    );
    assert_eq!(task.proposed_actions.len(), 1);
    let proposed = &task.proposed_actions[0];
    assert_eq!(proposed.tool_name, "create_calendar_meeting");
    assert_eq!(proposed.arguments["time_slot"], "下週三 14:00-15:00");
    assert!(task.execution_results.is_empty());
    assert!(task.final_report.is_none());

    // Prep is read-only: nothing has been written anywhere yet.
    assert!(h.mock_tools.meetings().await.is_empty());

    // Boss got the immediate ack and nothing else so far.
    assert_eq!(h.outbound_texts(BOSS).await, vec![ACK_TEXT]);
    assert!(h.cards(BOSS).await.is_empty());

    // The assignee got the Approval Card with both postback buttons.
    let cards = h.cards(MING).await;
    assert_eq!(cards.len(), 1);
    let texts = flex_texts(&cards[0]);
    assert!(texts.contains(&"主管交辦任務 • 待核准".to_string()));
    assert!(texts.iter().any(|t| t.contains("120萬")));
    assert!(texts.iter().any(|t| t.contains("建立會議")));
    assert_eq!(
        flex_postbacks(&cards[0]),
        vec![
            format!("action=approve&task_id={task_id}"),
            format!("action=reject&task_id={task_id}"),
        ]
    );

    // Model tiering: the Supervisor parsed intent in JSON mode with no tools; the staff
    // model was only ever offered the assignee's READ-ONLY tools.
    let supervisor_calls = llm.calls_to(SUPERVISOR_MODEL);
    assert_eq!(supervisor_calls.len(), 1);
    assert!(supervisor_calls[0].json_mode && supervisor_calls[0].offered_tools.is_empty());
    let staff_calls = llm.calls_to(STAFF_MODEL);
    assert_eq!(staff_calls.len(), 2, "one tool turn + one final answer");
    for call in &staff_calls {
        assert_eq!(
            call.offered_tools,
            vec!["check_calendar", "query_crm_quotes"]
        );
    }

    // --- Assignee taps Approve -> resume from SQLite -> write executes -> report ---
    let approve = NormalizedEvent::from_decision_data(sim(MING), &flex_postbacks(&cards[0])[0])
        .expect("button payload parses");
    assert_eq!(
        h.send(approve).await.expect("approve"),
        EventOutcome::Completed {
            task_id: task_id.clone()
        }
    );

    let meetings = h.mock_tools.meetings().await;
    assert_eq!(meetings.len(), 1, "the approved write ran exactly once");
    assert_eq!(meetings[0].employee_id, "emp_ming");
    assert_eq!(meetings[0].time_slot, "下週三 14:00-15:00");
    assert_eq!(meetings[0].attendees, vec!["李副總", "王小明"]);

    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::Completed);
    assert_eq!(task.execution_results.len(), 1);
    assert_eq!(task.execution_results[0]["status"], "success");
    assert_eq!(
        task.execution_results[0]["tool_name"],
        "create_calendar_meeting"
    );
    assert_eq!(
        task.execution_results[0]["result"]["meeting_id"],
        meetings[0].meeting_id.as_str()
    );
    let report = task.final_report.clone().expect("final report persisted");
    assert!(report.contains("王小明"));

    // Short confirmation to the assignee; Completion Card to the boss.
    assert_eq!(
        h.outbound_texts(MING).await,
        vec!["✅ 已核准並執行完成，結果已回報陳總經理。"]
    );
    let boss_cards = h.cards(BOSS).await;
    assert_eq!(boss_cards.len(), 1);
    let texts = flex_texts(&boss_cards[0]);
    assert!(texts.contains(&"任務結案回報".to_string()));
    assert!(texts.contains(&"負責人：王小明".to_string()));
    assert!(texts.contains(&"已完成".to_string()));
    assert!(texts.contains(&report));
    assert!(texts.iter().any(|t| t.contains(&meetings[0].meeting_id)));
    assert!(texts.contains(&format!("Task / Audit ID: {task_id}")));
    assert!(
        flex_postbacks(&boss_cards[0]).is_empty(),
        "report card has no buttons"
    );

    // --- The audit log tells the whole story, in order, with identities ---
    let trail = h.trail(&task_id).await;
    assert_eq!(
        action_types(&trail),
        vec![
            "INSTRUCTION_RECEIVED",
            "TASK_DISPATCHED",
            "AGENT_HANDOFF",
            "TOOL_CALL", // query_crm_quotes
            "TOOL_CALL", // check_calendar
            "PREP_COMPLETED",
            "APPROVAL_REQUESTED",
            "HITL_APPROVED",
            "TOOL_CALL", // create_calendar_meeting
            "TASK_COMPLETED",
            "REPORT_DELIVERED",
        ]
    );
    assert!(trail.iter().all(|r| r.task_id == task_id));

    let dispatched = &trail[1];
    assert_eq!(
        (dispatched.actor_id.as_str(), dispatched.agent_name.as_str()),
        ("emp_boss", "SupervisorAgent")
    );
    assert_eq!(detail(dispatched)["assignee_id"], "emp_ming");

    for (record, tool) in [
        (&trail[3], "query_crm_quotes"),
        (&trail[4], "check_calendar"),
    ] {
        assert_eq!(record.tool_name.as_deref(), Some(tool));
        assert_eq!(record.agent_name, "PersonalAgent");
        assert_eq!(record.actor_id, "emp_ming");
        assert_eq!(record.on_behalf_of_id, "emp_boss");
        assert_eq!(record.status, "SUCCESS");
        assert_eq!(detail(record)["approval_granted"], false);
        assert_eq!(detail(record)["risk_level"], "ReadOnly");
    }

    let approved = &trail[7];
    assert_eq!(approved.actor_id, "emp_ming");
    assert_eq!(approved.on_behalf_of_id, "emp_boss");

    let write = &trail[8];
    assert_eq!(write.tool_name.as_deref(), Some("create_calendar_meeting"));
    assert_eq!(
        write.actor_id, "emp_ming",
        "the approver is the actor of the write"
    );
    assert_eq!(
        write.on_behalf_of_id, "emp_boss",
        "performed on behalf of the requester"
    );
    assert_eq!(write.agent_name, "TaskWorkflowEngine");
    assert_eq!(write.status, "SUCCESS");
    let write_detail = detail(write);
    assert_eq!(write_detail["approval_granted"], true);
    assert_eq!(write_detail["risk_level"], "WriteRequiresApproval");
    assert_eq!(
        write_detail["result"]["meeting_id"],
        meetings[0].meeting_id.as_str()
    );

    let delivered = &trail[10];
    assert_eq!(delivered.agent_name, "SupervisorAgent");
    assert_eq!(detail(delivered)["summary_source"], "llm");
}

// ---------------------------------------------------------------------------
// Rejection path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rejection_path_never_executes_the_write_tool() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;
    let task_id = h.dispatch(INSTRUCTION).await;

    let reject = NormalizedEvent::from_decision_data(sim(MING),
        &format!("action=reject&task_id={task_id}&comment=%E5%AE%A2%E6%88%B6%E4%B8%8B%E9%80%B1%E5%87%BA%E5%9C%8B"),
    )
    .expect("parses");
    assert_eq!(
        h.send(reject).await.expect("reject"),
        EventOutcome::Rejected {
            task_id: task_id.clone()
        }
    );

    // The write tool was never executed: no meeting, no execution results, and not a
    // single write-tool entry in the audit trail.
    assert!(h.mock_tools.meetings().await.is_empty());
    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::Rejected);
    assert!(task.execution_results.is_empty());
    assert_eq!(
        task.proposed_actions.len(),
        1,
        "the draft is kept for the record"
    );

    let trail = h.trail(&task_id).await;
    assert!(trail
        .iter()
        .all(|r| r.tool_name.as_deref() != Some("create_calendar_meeting")));
    assert_eq!(
        action_types(&trail)[7..],
        ["HITL_REJECTED", "REPORT_DELIVERED"]
    );
    let rejected = &trail[7];
    assert_eq!(
        (
            rejected.actor_id.as_str(),
            rejected.on_behalf_of_id.as_str()
        ),
        ("emp_ming", "emp_boss")
    );
    assert_eq!(detail(rejected)["comment"], "客戶下週出國");

    // The assignee is told nothing was written; the boss is notified with a card.
    assert_eq!(
        h.outbound_texts(MING).await,
        vec!["已退回此任務，未執行任何寫入動作，並已通知陳總經理。"]
    );
    let boss_cards = h.cards(BOSS).await;
    assert_eq!(boss_cards.len(), 1);
    let texts = flex_texts(&boss_cards[0]);
    assert!(texts.contains(&"任務結案回報".to_string()));
    assert!(texts.contains(&"已退回".to_string()));
    assert!(texts.contains(&"已退回：未執行任何寫入動作".to_string()));
    assert_eq!(
        task.final_report.as_deref(),
        Some("王小明已退回此任務，未建立任何會議。")
    );

    // A rejected task cannot be approved afterwards.
    let late_approve = h.decide(MING, ApprovalDecision::Approve, &task_id).await;
    assert!(matches!(
        late_approve,
        Err(WorkflowError::NotAwaitingApproval {
            status: TaskStatus::Rejected,
            ..
        })
    ));
    assert!(h.mock_tools.meetings().await.is_empty());
}

// ---------------------------------------------------------------------------
// Security invariants of the tool layer
// ---------------------------------------------------------------------------

fn context_for(
    actor_id: &str,
    allowed_tools: &[&str],
    approval_granted: bool,
) -> ToolExecutionContext {
    ToolExecutionContext {
        actor_id: actor_id.to_string(),
        on_behalf_of_id: "emp_boss".to_string(),
        allowed_tools: allowed_tools
            .iter()
            .map(|t| t.to_string())
            .collect::<HashSet<_>>(),
        task_id: "security-test".to_string(),
        approval_granted,
        agent_name: "test".to_string(),
    }
}

#[tokio::test]
async fn tool_outside_allowed_tools_is_denied_and_audited() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;
    // emp_lin (Legal) is only allowed `query_contract_templates`.
    let lin = context_for("emp_lin", &["query_contract_templates"], false);

    let result = h
        .state
        .tools
        .execute(
            &lin,
            "query_crm_quotes",
            json!({ "client_name": "大安科技" }),
        )
        .await;
    match result {
        Err(ToolError::PermissionDenied { tool, actor_id }) => {
            assert_eq!(tool, "query_crm_quotes");
            assert_eq!(actor_id, "emp_lin");
        }
        other => panic!("expected PermissionDenied, got {other:?}"),
    }

    let trail = h.trail("security-test").await;
    assert_eq!(
        trail.len(),
        1,
        "the denial is audited and nothing else happened"
    );
    let denied = &trail[0];
    assert_eq!(denied.action_type, "PERMISSION_DENIED");
    assert_eq!(denied.status, "DENIED");
    assert_eq!(denied.actor_id, "emp_lin");
    assert_eq!(denied.on_behalf_of_id, "emp_boss");
    assert_eq!(denied.tool_name.as_deref(), Some("query_crm_quotes"));

    // Approval does not widen the allow-list either.
    let lin_approved = context_for("emp_lin", &["query_contract_templates"], true);
    let result = h
        .state
        .tools
        .execute(
            &lin_approved,
            "create_calendar_meeting",
            meeting_arguments("下週三 14:00-15:00"),
        )
        .await;
    assert!(matches!(result, Err(ToolError::PermissionDenied { .. })));
    assert!(h.mock_tools.meetings().await.is_empty());

    // Her own tool still works and is audited as a normal call.
    let ok = h
        .state
        .tools
        .execute(
            &lin,
            "query_contract_templates",
            json!({ "keyword": "NDA" }),
        )
        .await
        .expect("allowed tool");
    assert_eq!(ok["templates"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        action_types(&h.trail("security-test").await),
        vec!["PERMISSION_DENIED", "PERMISSION_DENIED", "TOOL_CALL"]
    );
}

#[tokio::test]
async fn write_tool_without_approval_is_blocked_and_audited() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;
    let ming_tools = [
        "query_crm_quotes",
        "check_calendar",
        "create_calendar_meeting",
        "draft_client_email",
    ];

    // Allowed tool, but no human approval on record.
    let unapproved = context_for("emp_ming", &ming_tools, false);
    let result = h
        .state
        .tools
        .execute(
            &unapproved,
            "create_calendar_meeting",
            meeting_arguments("下週三 14:00-15:00"),
        )
        .await;
    match result {
        Err(ToolError::ApprovalRequired { tool }) => assert_eq!(tool, "create_calendar_meeting"),
        other => panic!("expected ApprovalRequired, got {other:?}"),
    }
    assert!(
        h.mock_tools.meetings().await.is_empty(),
        "nothing was written"
    );

    let trail = h.trail("security-test").await;
    assert_eq!(trail.len(), 1);
    assert_eq!(trail[0].action_type, "BLOCKED_UNAPPROVED_WRITE");
    assert_eq!(trail[0].status, "BLOCKED");
    assert_eq!(trail[0].actor_id, "emp_ming");
    assert_eq!(
        trail[0].tool_name.as_deref(),
        Some("create_calendar_meeting")
    );

    // The same call with approval goes through — the gate is the only difference.
    let approved = context_for("emp_ming", &ming_tools, true);
    h.state
        .tools
        .execute(
            &approved,
            "create_calendar_meeting",
            meeting_arguments("下週三 14:00-15:00"),
        )
        .await
        .expect("approved write");
    assert_eq!(h.mock_tools.meetings().await.len(), 1);

    // Malformed arguments are rejected before the provider is touched.
    let bad = h
        .state
        .tools
        .execute(
            &approved,
            "draft_client_email",
            json!({ "recipient": "李副總" }),
        )
        .await;
    assert!(matches!(bad, Err(ToolError::InvalidArguments { .. })));
    assert!(h.mock_tools.email_drafts().await.is_empty());
}

#[tokio::test]
async fn model_that_calls_a_write_tool_during_prep_is_stopped_by_the_registry() {
    let (h, _llm) = Harness::scripted(StaffScript::AttemptsWriteDuringPrep).await;
    let task_id = h.dispatch(INSTRUCTION).await;

    // The write tool was never offered to the model; it called it anyway and the
    // registry refused. The task still lands in AwaitingApproval with a proposal.
    assert!(h.mock_tools.meetings().await.is_empty());
    let trail = h.trail(&task_id).await;
    let blocked: Vec<_> = trail
        .iter()
        .filter(|r| r.action_type == "BLOCKED_UNAPPROVED_WRITE")
        .collect();
    assert_eq!(blocked.len(), 1);
    assert_eq!(
        blocked[0].tool_name.as_deref(),
        Some("create_calendar_meeting")
    );
    assert_eq!(blocked[0].agent_name, "PersonalAgent");
    assert_eq!(blocked[0].actor_id, "emp_ming");

    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::AwaitingApproval);
    assert_eq!(task.proposed_actions.len(), 1);

    // Only after the human approves does the very same call succeed.
    h.decide(MING, ApprovalDecision::Approve, &task_id)
        .await
        .expect("approve");
    assert_eq!(h.mock_tools.meetings().await.len(), 1);
}

#[tokio::test]
async fn permission_isolation_holds_end_to_end_for_the_legal_employee() {
    let (h, llm) = Harness::scripted(StaffScript::Overstepping).await;
    let task_id = h
        .dispatch("請美玲查一下大安科技的 Q3 報價，並整理合約範本")
        .await;

    let task = h.task(&task_id).await;
    assert_eq!(task.assignee_id, "emp_lin");
    // Only her single read-only tool was ever offered to the model.
    for call in llm.calls_to(STAFF_MODEL) {
        assert_eq!(call.offered_tools, vec!["query_contract_templates"]);
    }

    let trail = h.trail(&task_id).await;
    let denied: Vec<_> = trail
        .iter()
        .filter(|r| r.action_type == "PERMISSION_DENIED")
        .collect();
    assert_eq!(denied.len(), 1, "the CRM call was refused");
    assert_eq!(denied[0].tool_name.as_deref(), Some("query_crm_quotes"));
    assert_eq!(denied[0].actor_id, "emp_lin");

    // Every drafted action was out of bounds (not hers / read-only / nonexistent), so
    // none reaches the approval card.
    let discarded: Vec<_> = trail
        .iter()
        .filter(|r| r.action_type == "PROPOSED_ACTION_DISCARDED")
        .filter_map(|r| r.tool_name.clone())
        .collect();
    assert_eq!(
        discarded,
        vec![
            "create_calendar_meeting",
            "query_contract_templates",
            "wire_money"
        ]
    );
    assert!(task.proposed_actions.is_empty());

    let card_texts = flex_texts(&h.cards(LIN).await[0]);
    assert!(card_texts.iter().any(|t| t.contains("無需執行寫入動作")));

    // Approving a task with no write actions completes without touching any system.
    assert_eq!(
        h.decide(LIN, ApprovalDecision::Approve, &task_id)
            .await
            .expect("approve"),
        EventOutcome::Completed {
            task_id: task_id.clone()
        }
    );
    assert!(h.mock_tools.meetings().await.is_empty());
    assert!(h.mock_tools.email_drafts().await.is_empty());
    assert!(h.task(&task_id).await.execution_results.is_empty());
}

// ---------------------------------------------------------------------------
// Who may do what
// ---------------------------------------------------------------------------

#[tokio::test]
async fn only_the_assignee_can_decide_and_only_once() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;
    let task_id = h.dispatch(INSTRUCTION).await;

    // A colleague and even the requesting boss cannot approve on the assignee's behalf.
    for (intruder, employee_id) in [(LIN, "emp_lin"), (BOSS, "emp_boss")] {
        let result = h
            .decide(intruder, ApprovalDecision::Approve, &task_id)
            .await;
        match result {
            Err(WorkflowError::NotAssignee { sender_id, .. }) => assert_eq!(sender_id, employee_id),
            other => panic!("expected NotAssignee, got {other:?}"),
        }
    }
    assert!(h.mock_tools.meetings().await.is_empty());
    assert_eq!(h.task(&task_id).await.status, TaskStatus::AwaitingApproval);
    let denied: Vec<_> = h
        .trail(&task_id)
        .await
        .into_iter()
        .filter(|r| r.action_type == "APPROVAL_DENIED")
        .map(|r| r.actor_id)
        .collect();
    assert_eq!(denied, vec!["emp_lin", "emp_boss"]);

    // Two approvals racing (double tap / webhook redelivery): exactly one executes.
    let (first, second) = tokio::join!(
        h.decide(MING, ApprovalDecision::Approve, &task_id),
        h.decide(MING, ApprovalDecision::Approve, &task_id),
    );
    let completed = [&first, &second]
        .iter()
        .filter(|r| matches!(r, Ok(EventOutcome::Completed { .. })))
        .count();
    let refused = [&first, &second]
        .iter()
        .filter(|r| matches!(r, Err(WorkflowError::NotAwaitingApproval { .. })))
        .count();
    assert_eq!((completed, refused), (1, 1), "got {first:?} and {second:?}");
    assert_eq!(
        h.mock_tools.meetings().await.len(),
        1,
        "the meeting was created exactly once"
    );

    // And a late third tap changes nothing.
    assert!(h
        .decide(MING, ApprovalDecision::Approve, &task_id)
        .await
        .is_err());
    assert!(h
        .decide(MING, ApprovalDecision::Reject, &task_id)
        .await
        .is_err());
    assert_eq!(h.mock_tools.meetings().await.len(), 1);
    assert_eq!(h.task(&task_id).await.status, TaskStatus::Completed);
    assert_eq!(
        h.cards(BOSS).await.len(),
        1,
        "the boss got exactly one report"
    );

    assert!(matches!(
        h.decide(MING, ApprovalDecision::Approve, "no-such-task")
            .await,
        Err(WorkflowError::TaskNotFound(_))
    ));
}

#[tokio::test]
async fn staff_and_unknown_senders_cannot_dispatch_tasks() {
    let (h, llm) = Harness::scripted(StaffScript::Diligent).await;

    let from_staff = h
        .send(NormalizedEvent::text(sim(MING), "請美玲幫我查合約"))
        .await;
    assert!(matches!(
        from_staff,
        Err(WorkflowError::NotAuthorizedToDelegate { ref employee_id, role: "Staff" }) if employee_id == "emp_ming"
    ));
    assert!(h.outbound_texts(MING).await[0].contains("僅開放主管"));

    let from_stranger = h
        .send(NormalizedEvent::text(sim("U_stranger"), INSTRUCTION))
        .await;
    assert!(
        matches!(from_stranger, Err(WorkflowError::UnknownSender(ref id)) if id == "simulator:U_stranger")
    );
    // The stranger is told who they are on the channel they wrote from: that is what
    // an administrator needs to bind the account to an employee.
    let hint = h.outbound_texts("U_stranger").await.remove(0);
    assert!(
        hint.contains("通道：simulator") && hint.contains("使用者 ID：U_stranger"),
        "{hint}"
    );

    assert!(h.all_tasks().await.is_empty());
    assert!(
        llm.calls().is_empty(),
        "no model call is spent on unauthorized senders"
    );
    let audit = h.all_audit().await;
    let mut actions: Vec<_> = audit
        .iter()
        .map(|r| (r.action_type.as_str(), r.status.as_str()))
        .collect();
    actions.sort();
    assert_eq!(
        actions,
        vec![
            ("INSTRUCTION_REJECTED", "DENIED"),
            ("UNKNOWN_SENDER", "DENIED")
        ]
    );
}

#[tokio::test]
async fn instruction_without_a_resolvable_assignee_is_bounced_back_to_the_boss() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;

    let result = h
        .send(NormalizedEvent::text(
            sim(BOSS),
            "幫我確認一下大安科技的報價",
        ))
        .await;
    assert!(matches!(
        result,
        Err(WorkflowError::Dispatch(AgentError::AssigneeNotFound { .. }))
    ));
    assert!(h.all_tasks().await.is_empty());
    assert!(h.outbound_texts(BOSS).await[0].contains("請在訊息中指明姓名"));
    assert!(h
        .all_audit()
        .await
        .iter()
        .any(|r| r.action_type == "DISPATCH_FAILED"));

    // The boss is in the directory but cannot be their own assignee.
    let self_assign = h
        .send(NormalizedEvent::text(sim(BOSS), "陳總自己處理"))
        .await;
    assert!(matches!(
        self_assign,
        Err(WorkflowError::Dispatch(AgentError::AssigneeNotFound { .. }))
    ));

    // The model answers "大家" (nobody in the directory) and the text names two
    // reports: that is ambiguous, not a coin flip.
    let ambiguous = h
        .send(NormalizedEvent::text(
            sim(BOSS),
            "大家注意，小明和美玲一起確認大安科技的報價",
        ))
        .await;
    match ambiguous {
        Err(WorkflowError::Dispatch(AgentError::AssigneeAmbiguous { candidates })) => {
            assert_eq!(candidates, vec!["王小明", "林美玲"]);
        }
        other => panic!("expected AssigneeAmbiguous, got {other:?}"),
    }
    assert!(h
        .outbound_texts(BOSS)
        .await
        .iter()
        .any(|t| t.contains("王小明、林美玲")));
    assert!(h.all_tasks().await.is_empty());
}

#[tokio::test]
async fn directory_fallback_resolves_an_alias_the_model_missed() {
    let (h, _llm) = Harness::scripted(StaffScript::ChattyThenCorrect).await;
    // The mock model does not recognise "Ming" and names a nonexistent colleague; the
    // Supervisor falls back to aliases literally present in the instruction.
    let task_id = h.dispatch("麻煩 Ming 整理大安科技的報價重點").await;
    assert_eq!(h.task(&task_id).await.assignee_id, "emp_ming");
}

#[tokio::test]
async fn managers_can_only_delegate_inside_their_own_reporting_line() {
    const TWO_TEAMS: &str = r#"
employees:
  - { employee_id: emp_boss, name: 陳總經理, role: Executive, department: 總經理室,
      channel_identities: { simulator: sim_boss } }
  - { employee_id: mgr_a, name: 甲經理, role: Manager, department: 業務一部, manager_id: emp_boss,
      channel_identities: { simulator: sim_mgr_a } }
  - { employee_id: mgr_b, name: 乙經理, role: Manager, department: 業務二部, manager_id: emp_boss,
      channel_identities: { simulator: sim_mgr_b } }
  - { employee_id: staff_a, name: 王小明, aliases: [小明], role: Staff, department: 業務一部, manager_id: mgr_a,
      channel_identities: { simulator: sim_ming },
      allowed_tools: [query_crm_quotes, check_calendar, create_calendar_meeting] }
  - { employee_id: staff_b, name: 林美玲, aliases: [美玲], role: Staff, department: 業務二部, manager_id: mgr_b,
      channel_identities: { simulator: sim_lin }, allowed_tools: [query_contract_templates] }
"#;
    let h = Harness::build_with_org(
        test_config("sqlite::memory:", &[]),
        Arc::new(MockLlmClient::new(StaffScript::ChattyThenCorrect)),
        TWO_TEAMS,
    )
    .await;

    // 甲經理 → 美玲 (who reports to 乙經理): refused, by name and by raw employee id.
    for instruction in ["請美玲整理合約範本", "請 staff_b 整理合約範本"] {
        let cross_team = h
            .send(NormalizedEvent::text(sim("sim_mgr_a"), instruction))
            .await;
        match cross_team {
            Err(WorkflowError::Dispatch(AgentError::NotInReportingLine {
                requester,
                assignee,
            })) => {
                assert_eq!(
                    (requester.as_str(), assignee.as_str()),
                    ("甲經理", "林美玲")
                );
            }
            other => panic!("expected NotInReportingLine for `{instruction}`, got {other:?}"),
        }
    }
    assert!(h.all_tasks().await.is_empty());
    assert!(h.outbound_texts("sim_mgr_a").await[0].contains("不在您的管理範圍內"));

    // 甲經理 → 小明 (own report) works; the executive can reach two levels down.
    let outcome = h
        .send(NormalizedEvent::text(sim("sim_mgr_a"), "請小明整理報價"))
        .await
        .expect("own report");
    let EventOutcome::AwaitingApproval { task_id } = outcome else {
        panic!("expected AwaitingApproval, got {outcome:?}");
    };
    let task = h.task(&task_id).await;
    assert_eq!(
        (task.requester_id.as_str(), task.assignee_id.as_str()),
        ("mgr_a", "staff_a")
    );
    assert!(matches!(
        h.send(NormalizedEvent::text(sim(BOSS), "請美玲整理合約範本"))
            .await,
        Ok(EventOutcome::AwaitingApproval { .. })
    ));
}

// ---------------------------------------------------------------------------
// Voice, model failure modes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn voice_instruction_is_transcribed_audited_and_dispatched() {
    let (h, llm) = Harness::scripted(StaffScript::Diligent).await;
    h.state
        .simulator
        .seed_audio("5551234", vec![7u8; 2048])
        .await;

    let outcome = h
        .send(NormalizedEvent::audio(sim(BOSS), "5551234"))
        .await
        .expect("audio");
    let EventOutcome::AwaitingApproval { task_id } = outcome else {
        panic!("expected AwaitingApproval, got {outcome:?}");
    };

    assert_eq!(
        llm.transcriptions.lock().expect("lock").clone(),
        vec![(2048, "5551234.m4a".to_string())]
    );
    let trail = h.trail(&task_id).await;
    assert_eq!(
        action_types(&trail)[..3],
        [
            "AUDIO_TRANSCRIBED",
            "INSTRUCTION_RECEIVED",
            "TASK_DISPATCHED"
        ]
    );
    let transcribed = detail(&trail[0]);
    assert_eq!(transcribed["transcript"], INSTRUCTION);
    assert_eq!(transcribed["stt_model"], "mock-stt");
    assert_eq!(detail(&trail[1])["modality"], "audio");
    assert_eq!(h.task(&task_id).await.assignee_id, "emp_ming");
    // The boss sees what was heard, then the ack.
    assert_eq!(
        h.outbound_texts(BOSS).await,
        vec![
            format!("🎤 語音辨識：「{INSTRUCTION}」"),
            ACK_TEXT.to_string()
        ]
    );

    // Missing audio content fails cleanly and creates nothing.
    let missing = h.send(NormalizedEvent::audio(sim(BOSS), "404")).await;
    assert!(matches!(missing, Err(WorkflowError::Audio(_))));
    assert_eq!(h.all_tasks().await.len(), 1);
    // Staff cannot use voice to delegate either — refused before any transcription.
    assert!(h
        .send(NormalizedEvent::audio(sim(MING), "5551234"))
        .await
        .is_err());
    assert_eq!(llm.transcriptions.lock().expect("lock").len(), 1);
}

#[tokio::test]
async fn prep_loop_is_bounded_and_a_runaway_model_fails_the_task() {
    let (h, llm) = Harness::scripted(StaffScript::NeverFinishes).await;

    let outcome = h
        .send(NormalizedEvent::text(sim(BOSS), INSTRUCTION))
        .await
        .expect("handled");
    let EventOutcome::Failed { task_id, .. } = outcome else {
        panic!("expected Failed, got {outcome:?}");
    };

    let staff_calls = llm.calls_to(STAFF_MODEL);
    assert_eq!(staff_calls.len(), 5, "ReAct loop is capped at 5 turns");
    assert!(staff_calls[..4].iter().all(|c| !c.offered_tools.is_empty()));
    assert!(
        staff_calls[4].offered_tools.is_empty(),
        "final turn offers no tools"
    );

    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::Failed);
    assert!(task.proposed_actions.is_empty());
    assert!(
        h.cards(MING).await.is_empty(),
        "no approval card for a failed prep"
    );
    assert!(h.mock_tools.meetings().await.is_empty());
    let boss_texts = h.outbound_texts(BOSS).await;
    assert_eq!(boss_texts.len(), 2);
    assert!(boss_texts[1].starts_with("⚠️ 任務「"));
    assert!(h
        .trail(&task_id)
        .await
        .iter()
        .any(|r| r.action_type == "TASK_FAILED"));

    // A failed task cannot be approved.
    assert!(matches!(
        h.decide(MING, ApprovalDecision::Approve, &task_id).await,
        Err(WorkflowError::NotAwaitingApproval {
            status: TaskStatus::Failed,
            ..
        })
    ));
}

#[tokio::test]
async fn off_contract_model_output_gets_one_corrective_turn() {
    let (h, llm) = Harness::scripted(StaffScript::ChattyThenCorrect).await;
    let task_id = h.dispatch(INSTRUCTION).await;

    assert_eq!(llm.calls_to(STAFF_MODEL).len(), 2);
    let task = h.task(&task_id).await;
    assert_eq!(
        task.prep_findings.as_deref(),
        Some("• 任務不需要查詢任何系統")
    );
    assert!(task.proposed_actions.is_empty());
}

#[tokio::test]
async fn report_still_reaches_the_boss_when_the_summary_model_is_down() {
    let llm = Arc::new(MockLlmClient::new(StaffScript::Diligent).failing_report());
    let h = Harness::new(llm).await;
    let task_id = h.dispatch(INSTRUCTION).await;

    assert_eq!(
        h.decide(MING, ApprovalDecision::Approve, &task_id)
            .await
            .expect("approve"),
        EventOutcome::Completed {
            task_id: task_id.clone()
        }
    );
    // The write happened, so the report must go out — from the template.
    assert_eq!(h.mock_tools.meetings().await.len(), 1);
    let report = h.task(&task_id).await.final_report.expect("report");
    assert!(
        report.starts_with("王小明已核准並完成「"),
        "template summary: {report}"
    );
    assert_eq!(h.cards(BOSS).await.len(), 1);
    let trail = h.trail(&task_id).await;
    let delivered = trail.last().expect("trail");
    assert_eq!(delivered.action_type, "REPORT_DELIVERED");
    assert_eq!(detail(delivered)["summary_source"], "template");
}

// ---------------------------------------------------------------------------
// Durability
// ---------------------------------------------------------------------------

struct TempDb {
    path: std::path::PathBuf,
}

impl TempDb {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("agent-os-test-{}.db", uuid::Uuid::new_v4()));
        Self { path }
    }

    fn url(&self) -> String {
        format!("sqlite://{}", self.path.display())
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.path.display()));
        }
    }
}

#[tokio::test]
async fn approval_survives_a_process_restart() {
    let db_file = TempDb::new();

    // --- Process #1: dispatch, prep, park in AwaitingApproval, then "crash" ---
    let task_id = {
        let h = Harness::build(
            test_config(&db_file.url(), &[]),
            Arc::new(MockLlmClient::new(StaffScript::Diligent)),
        )
        .await;
        let task_id = h.dispatch(INSTRUCTION).await;
        assert!(h.mock_tools.meetings().await.is_empty());
        task_id
        // Everything in memory (engine, agents, channel feed, tool state) is dropped.
    };

    // --- Process #2: brand-new engine over the same database file ---
    let h = Harness::build(
        test_config(&db_file.url(), &[]),
        Arc::new(MockLlmClient::new(StaffScript::Diligent)),
    )
    .await;
    assert_eq!(
        h.state
            .engine
            .recover_interrupted_tasks()
            .await
            .expect("recover"),
        0,
        "a task waiting for a human is not 'interrupted'"
    );
    let task = h.task(&task_id).await;
    assert_eq!(task.status, TaskStatus::AwaitingApproval);
    assert_eq!(task.proposed_actions.len(), 1);
    assert_eq!(
        task.reply_to,
        Some(sim(BOSS)),
        "where to send the report is part of the durable task"
    );

    // The decision resumes purely from SQLite and executes the stored proposal.
    assert_eq!(
        h.decide(MING, ApprovalDecision::Approve, &task_id)
            .await
            .expect("approve"),
        EventOutcome::Completed {
            task_id: task_id.clone()
        }
    );
    let meetings = h.mock_tools.meetings().await;
    assert_eq!(meetings.len(), 1);
    assert_eq!(meetings[0].time_slot, "下週三 14:00-15:00");
    assert_eq!(h.task(&task_id).await.status, TaskStatus::Completed);
    assert_eq!(h.cards(BOSS).await.len(), 1);
    // The audit trail spans both processes.
    let trail = h.trail(&task_id).await;
    assert_eq!(
        trail.first().map(|r| r.action_type.as_str()),
        Some("INSTRUCTION_RECEIVED")
    );
    assert_eq!(
        trail.last().map(|r| r.action_type.as_str()),
        Some("REPORT_DELIVERED")
    );
}

#[tokio::test]
async fn tasks_interrupted_mid_flight_are_closed_on_startup() {
    let (h, _llm) = Harness::scripted(StaffScript::Diligent).await;

    // Simulate rows left behind by a crash at each non-durable stage.
    let mut in_prep =
        TaskContract::new_dispatched("stuck-prep", "emp_boss", "emp_ming", "準備到一半");
    in_prep.status = TaskStatus::PrepRunning;
    let mut mid_execution =
        TaskContract::new_dispatched("stuck-exec", "emp_boss", "emp_ming", "執行到一半");
    mid_execution.status = TaskStatus::Approved;
    for task in [&in_prep, &mid_execution] {
        h.state.tasks.insert(task).await.expect("insert");
    }
    let waiting = h.dispatch(INSTRUCTION).await;

    assert_eq!(
        h.state
            .engine
            .recover_interrupted_tasks()
            .await
            .expect("recover"),
        2
    );
    assert_eq!(h.task("stuck-prep").await.status, TaskStatus::Failed);
    assert_eq!(h.task("stuck-exec").await.status, TaskStatus::Failed);
    assert_eq!(h.task(&waiting).await.status, TaskStatus::AwaitingApproval);
    assert_eq!(
        action_types(&h.trail("stuck-exec").await),
        vec!["TASK_RECOVERED"]
    );
    assert_eq!(
        h.outbound_texts(BOSS)
            .await
            .iter()
            .filter(|t| t.contains("已中止"))
            .count(),
        2
    );
    // Idempotent.
    assert_eq!(
        h.state
            .engine
            .recover_interrupted_tasks()
            .await
            .expect("recover"),
        0
    );
}

// ---------------------------------------------------------------------------
// HTTP surface: dashboard, simulator API
// ---------------------------------------------------------------------------

async fn get(app: &Router, uri: &str) -> (StatusCode, String) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

async fn get_json(app: &Router, uri: &str) -> Value {
    let (status, body) = get(app, uri).await;
    assert_eq!(status, StatusCode::OK, "GET {uri}: {body}");
    serde_json::from_str(&body).expect("json body")
}

async fn post_raw(
    app: &Router,
    uri: &str,
    headers: &[(&str, &str)],
    body: impl Into<Body>,
) -> (StatusCode, String) {
    let mut request = Request::builder().method("POST").uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(body.into()).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

async fn post(
    app: &Router,
    uri: &str,
    headers: &[(&str, &str)],
    body: impl Into<Body>,
) -> (StatusCode, Value) {
    let (status, body) = post_raw(app, uri, headers, body).await;
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

/// Poll until `check` holds. Webhooks return before the workflow has run.
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..500 {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

async fn post_json(app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    post(
        app,
        uri,
        &[("content-type", "application/json")],
        body.to_string(),
    )
    .await
}

/// Poll `/api/tasks` until the newest task reaches `status`.
async fn wait_for_status(app: &Router, status: &str) -> Value {
    for _ in 0..500 {
        let tasks = get_json(app, "/api/tasks").await;
        if tasks[0]["status"] == status {
            return tasks[0].clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "no task reached {status}: {}",
        get_json(app, "/api/tasks").await
    );
}

#[tokio::test]
async fn simulator_http_flow_runs_the_same_pipeline_with_the_offline_llm() {
    // No API key at all: the scripted offline LLM drives the real pipeline, exactly as
    // a bare `cargo run` does.
    let h = Harness::new(Arc::new(OfflineDemoLlmClient::new())).await;
    let app = h.app();

    let (status, html) = get(&app, "/dashboard").await;
    assert_eq!(status, StatusCode::OK);
    assert!(html.contains("<html") && html.contains("Control Tower"));
    let (status, _) = get(&app, "/").await;
    assert_eq!(status, StatusCode::SEE_OTHER);
    assert_eq!(get_json(&app, "/healthz").await["status"], "ok");

    let meta = get_json(&app, "/api/meta").await;
    assert_eq!(meta["mode"], "simulator");
    assert_eq!(
        meta["channels"],
        json!([{ "id": "simulator", "webhook": false, "simulator": true }])
    );
    assert_eq!(meta["simulator_input_enabled"], true);
    assert_eq!(meta["models"]["staff"], STAFF_MODEL);
    let org = get_json(&app, "/api/org").await;
    assert_eq!(org.as_array().map(Vec::len), Some(3));
    assert_eq!(org[1]["name"], "王小明");
    assert_eq!(
        org[1]["channel_identities"],
        json!({ "simulator": "sim_ming" })
    );
    assert_eq!(org[2]["allowed_tools"], json!(["query_contract_templates"]));
    let tools = get_json(&app, "/api/tools").await;
    let risk: Vec<(&str, &str)> = tools
        .as_array()
        .expect("array")
        .iter()
        .map(|t| {
            (
                t["name"].as_str().unwrap_or(""),
                t["risk_level"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert_eq!(
        risk,
        vec![
            ("check_calendar", "ReadOnly"),
            ("create_calendar_meeting", "WriteRequiresApproval"),
            ("draft_client_email", "WriteRequiresApproval"),
            ("query_contract_templates", "ReadOnly"),
            ("query_crm_quotes", "ReadOnly"),
        ]
    );

    // Boss phone sends the instruction.
    let (status, body) = post_json(
        &app,
        "/api/simulator/text",
        json!({ "employee_id": "emp_boss", "text": INSTRUCTION }),
    )
    .await;
    assert_eq!(
        (status, body),
        (StatusCode::ACCEPTED, json!({ "accepted": true }))
    );

    let task = wait_for_status(&app, "AwaitingApproval").await;
    let task_id = task["task_id"].as_str().expect("task id").to_string();
    assert_eq!(task["assignee_id"], "emp_ming");
    assert!(task["prep_findings"]
        .as_str()
        .expect("findings")
        .contains("120萬"));
    assert_eq!(
        task["proposed_actions"][0]["tool_name"],
        "create_calendar_meeting"
    );
    assert!(h.mock_tools.meetings().await.is_empty());

    // The subordinate's phone shows the Approval Card; tap its green button.
    let messages = get_json(&app, "/api/simulator/messages").await;
    let feed = messages.as_array().expect("array");
    assert_eq!(feed[0]["direction"], "inbound");
    assert_eq!(feed[0]["channel"], "simulator");
    assert_eq!(feed[0]["employee_id"], "emp_boss");
    assert_eq!(feed[0]["text"], INSTRUCTION);
    let card = feed
        .iter()
        .find(|m| m["kind"] == "card" && m["employee_id"] == "emp_ming")
        .expect("approval card in the feed");
    let approve_data = flex_postbacks(&card["flex"])[0].clone();
    assert_eq!(approve_data, format!("action=approve&task_id={task_id}"));

    let (status, _) = post_json(
        &app,
        "/api/simulator/postback",
        json!({ "employee_id": "emp_ming", "data": approve_data }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let task = wait_for_status(&app, "Completed").await;
    assert_eq!(task["execution_results"][0]["status"], "success");
    assert!(task["final_report"]
        .as_str()
        .expect("report")
        .contains("王小明"));
    let meetings = h.mock_tools.meetings().await;
    assert_eq!(meetings.len(), 1);
    assert_eq!(meetings[0].title, "與大安科技李副總確認 Q3 報價與 SLA 條款");

    // The boss's phone receives the Completion Card (delivered just after the status flips).
    let mut boss_has_report = false;
    for _ in 0..200 {
        let feed = get_json(&app, "/api/simulator/messages").await;
        boss_has_report = feed.as_array().expect("array").iter().any(|m| {
            m["kind"] == "card" && m["employee_id"] == "emp_boss" && m["direction"] == "outbound"
        });
        if boss_has_report {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(boss_has_report);

    // Audit API: newest first, filterable by task.
    let audit = get_json(
        &app,
        &format!("/api/audit-logs?task_id={task_id}&limit=500"),
    )
    .await;
    let actions: Vec<&str> = audit
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|r| r["action_type"].as_str())
        .collect();
    assert!(actions.contains(&"HITL_APPROVED") && actions.contains(&"TOOL_CALL"));
    assert_eq!(actions.last(), Some(&"INSTRUCTION_RECEIVED"));
    assert_eq!(
        get_json(&app, "/api/audit-logs?limit=2")
            .await
            .as_array()
            .map(Vec::len),
        Some(2)
    );

    // Input validation on the simulator endpoints.
    let cases = [
        (
            "/api/simulator/text",
            json!({ "employee_id": "emp_boss", "text": "   " }),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/simulator/text",
            json!({ "employee_id": "ghost", "text": "hi" }),
            StatusCode::NOT_FOUND,
        ),
        (
            "/api/simulator/text",
            json!({ "text": "hi" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/simulator/postback",
            json!({ "employee_id": "emp_ming", "data": "action=nuke&task_id=x" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/simulator/postback",
            json!({ "employee_id": "emp_ming", "data": "action=approve" }),
            StatusCode::BAD_REQUEST,
        ),
    ];
    for (uri, body, expected) in cases {
        let (status, error) = post_json(&app, uri, body.clone()).await;
        assert_eq!(status, expected, "{uri} {body}");
        assert!(
            error["error"]["message"].is_string(),
            "errors are JSON: {error}"
        );
    }

    // No external channel is connected, so no webhook exists: not for a platform this
    // build has an adapter for, not for the simulator, not for anything else.
    for channel in ["line", "simulator", "anything"] {
        let uri = format!("/webhook/{channel}");
        let (status, error) = post(&app, &uri, &[("x-line-signature", "x")], "{}").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        assert_eq!(error["error"]["code"], "not_found");
    }
}

#[tokio::test]
async fn offline_demo_shows_permission_isolation_for_legal() {
    let h = Harness::new(Arc::new(OfflineDemoLlmClient::new())).await;
    let task_id = h
        .dispatch("請美玲查一下大安科技的 Q3 報價，並整理合約範本")
        .await;

    let task = h.task(&task_id).await;
    assert_eq!(task.assignee_id, "emp_lin");
    let findings = task.prep_findings.expect("findings");
    assert!(findings.contains("無法使用 query_crm_quotes"), "{findings}");
    assert!(findings.contains("可用合約範本"), "{findings}");
    assert!(task.proposed_actions.is_empty());
    assert!(h
        .trail(&task_id)
        .await
        .iter()
        .any(|r| r.action_type == "PERMISSION_DENIED" && r.actor_id == "emp_lin"));
}

// ---------------------------------------------------------------------------
// Channels: the real LINE adapter, end to end
// ---------------------------------------------------------------------------

const LINE_SECRET: &str = "test-channel-secret";
const LINE_TOKEN: &str = "test-access-token";
const LINE_BOSS: &str = "Uboss000000000000000000000000001";
const LINE_MING: &str = "Uming000000000000000000000000001";
const LINE_LIN: &str = "Ulin0000000000000000000000000001";

/// A local stand-in for the LINE platform API. The real `LineChannelAdapter` is
/// pointed at it, so what it records is exactly what LINE would have received.
struct LineApiStub {
    base_url: String,
    pushes: Arc<Mutex<Vec<Value>>>,
    authorizations: Arc<Mutex<Vec<String>>>,
}

impl LineApiStub {
    async fn start() -> Self {
        let pushes: Arc<Mutex<Vec<Value>>> = Arc::default();
        let authorizations: Arc<Mutex<Vec<String>>> = Arc::default();
        let (recorded_pushes, recorded_auth) = (pushes.clone(), authorizations.clone());
        let api = Router::new().route(
            "/v2/bot/message/push",
            routing::post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let (pushes, auth) = (recorded_pushes.clone(), recorded_auth.clone());
                async move {
                    let authorization = headers
                        .get("authorization")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    auth.lock().expect("lock").push(authorization);
                    pushes.lock().expect("lock").push(body);
                    Json(json!({}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let base_url = format!("http://{}", listener.local_addr().expect("local addr"));
        tokio::spawn(async move {
            axum::serve(listener, api).await.expect("stub serves");
        });
        Self {
            base_url,
            pushes,
            authorizations,
        }
    }

    /// The real adapter, talking to this stub instead of api.line.me.
    fn adapter(&self) -> Arc<LineChannelAdapter> {
        Arc::new(
            LineChannelAdapter::new(LINE_SECRET, LINE_TOKEN)
                .expect("adapter")
                .with_endpoints(self.base_url.clone(), self.base_url.clone()),
        )
    }

    /// Every push request body, in arrival order.
    fn pushes(&self) -> Vec<Value> {
        self.pushes.lock().expect("lock").clone()
    }

    /// The messages pushed to one LINE user, in order.
    fn pushed_to(&self, user_id: &str) -> Vec<Value> {
        self.pushes()
            .into_iter()
            .filter(|push| push["to"] == user_id)
            .map(|push| push["messages"][0].clone())
            .collect()
    }

    async fn wait_for_pushes(&self, count: usize) -> Vec<Value> {
        eventually(&format!("{count} LINE pushes"), || async {
            self.pushes().len() >= count
        })
        .await;
        self.pushes()
    }
}

fn line_text_event(user_id: &str, text: &str) -> String {
    json!({
        "destination": "Ubot",
        "events": [{
            "type": "message",
            "source": { "type": "user", "userId": user_id },
            "message": { "type": "text", "id": "1", "text": text }
        }]
    })
    .to_string()
}

fn line_postback_event(user_id: &str, data: &str) -> String {
    json!({
        "destination": "Ubot",
        "events": [{
            "type": "postback",
            "source": { "type": "user", "userId": user_id },
            "postback": { "data": data }
        }]
    })
    .to_string()
}

/// Deliver a webhook the way LINE does: raw body plus its HMAC signature.
async fn post_line_webhook(app: &Router, line: &LineChannelAdapter, body: String) -> StatusCode {
    let signature = line.sign(body.as_bytes()).expect("signature");
    let (status, _) = post(
        app,
        "/webhook/line",
        &[("x-line-signature", &signature)],
        body,
    )
    .await;
    status
}

#[tokio::test]
async fn line_adapter_carries_the_whole_flow_between_its_webhook_and_push_api() {
    let stub = LineApiStub::start().await;
    let line = stub.adapter();
    // Boss and 小明 have bound their LINE accounts; 美玲 has not.
    let h = Harness::build_with_channels(
        test_config("sqlite::memory:", &[]),
        Arc::new(MockLlmClient::new(StaffScript::Diligent)),
        DEFAULT_ORG_DIRECTORY_YAML,
        &[
            ("BOSS_LINE_USER_ID", LINE_BOSS),
            ("STAFF_MING_LINE_USER_ID", LINE_MING),
        ],
        vec![ChannelRegistration::with_webhook(line.clone())],
    )
    .await;
    let app = h.app();

    let meta = get_json(&app, "/api/meta").await;
    assert_eq!(meta["mode"], "live");
    assert_eq!(
        meta["channels"],
        json!([{ "id": "line", "webhook": true, "simulator": false }]),
        "a real channel is connected, so the simulator channel is switched off"
    );
    assert_eq!(meta["simulator_input_enabled"], false);

    // With a real channel wired up, the impersonation endpoints are closed by default.
    let (status, error) = post_json(
        &app,
        "/api/simulator/text",
        json!({ "employee_id": "emp_boss", "text": INSTRUCTION }),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(error["error"]["code"], "forbidden");

    // --- Authentication: missing, wrong, and body-mismatched signatures get 401 ---
    let body = line_text_event(LINE_BOSS, INSTRUCTION);
    let signature = line.sign(body.as_bytes()).expect("signature");
    let (status, _) = post(&app, "/webhook/line", &[], body.clone()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = post(
        &app,
        "/webhook/line",
        &[("x-line-signature", "AAAA")],
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let tampered = body.replace("小明", "美玲");
    let (status, _) = post(
        &app,
        "/webhook/line",
        &[("x-line-signature", &signature)],
        tampered,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert!(
        h.all_tasks().await.is_empty(),
        "rejected webhooks never reach the engine"
    );
    // LINE's "Verify" button: signed, empty event list.
    let verify = r#"{"destination":"Ubot","events":[]}"#.to_string();
    assert_eq!(post_line_webhook(&app, &line, verify).await, StatusCode::OK);
    assert!(stub.pushes().is_empty());

    // --- Boss instructs on LINE: ack to the boss, approval card to 小明, both pushed ---
    assert_eq!(post_line_webhook(&app, &line, body).await, StatusCode::OK);
    let task = wait_for_status(&app, "AwaitingApproval").await;
    let task_id = task["task_id"].as_str().expect("task id").to_string();
    assert_eq!(task["requester_id"], "emp_boss");
    assert_eq!(task["assignee_id"], "emp_ming");
    assert_eq!(
        task["reply_to"],
        json!({ "channel": "line", "user_id": LINE_BOSS })
    );

    let pushes = stub.wait_for_pushes(2).await;
    assert_eq!(pushes[0]["to"], LINE_BOSS);
    assert_eq!(
        pushes[0]["messages"],
        json!([{ "type": "text", "text": ACK_TEXT }])
    );
    assert_eq!(pushes[1]["to"], LINE_MING);
    let card = &pushes[1]["messages"][0];
    assert_eq!(card["type"], "flex");
    assert!(card["altText"]
        .as_str()
        .expect("altText")
        .starts_with("【待核准】陳總經理交辦任務"));
    assert_eq!(card["contents"]["type"], "bubble");
    let buttons = flex_postbacks(&card["contents"]);
    assert_eq!(
        buttons,
        vec![
            format!("action=approve&task_id={task_id}"),
            format!("action=reject&task_id={task_id}"),
        ]
    );

    // --- 小明 taps the green button in LINE: the postback resumes the task ---
    let approve = line_postback_event(LINE_MING, &buttons[0]);
    assert_eq!(
        post_line_webhook(&app, &line, approve).await,
        StatusCode::OK
    );
    wait_for_status(&app, "Completed").await;
    assert_eq!(h.mock_tools.meetings().await.len(), 1);

    let pushes = stub.wait_for_pushes(4).await;
    assert_eq!(
        stub.pushed_to(LINE_MING)[1],
        json!({ "type": "text", "text": "✅ 已核准並執行完成，結果已回報陳總經理。" })
    );
    let report = &stub.pushed_to(LINE_BOSS)[1];
    assert_eq!(report["type"], "flex");
    assert!(report["altText"]
        .as_str()
        .expect("altText")
        .starts_with("【任務結案回報】王小明｜已完成"));
    assert_eq!(pushes.len(), 4, "nothing else was pushed");
    assert!(stub
        .authorizations
        .lock()
        .expect("lock")
        .iter()
        .all(|authorization| authorization == &format!("Bearer {LINE_TOKEN}")));

    // --- The dashboard mirrors the LINE conversation, mapped back to employees ---
    let feed = get_json(&app, "/api/simulator/messages").await;
    let feed = feed.as_array().expect("array");
    assert!(feed.iter().all(|m| m["channel"] == "line"));
    assert!(feed.iter().any(|m| m["direction"] == "inbound"
        && m["employee_id"] == "emp_boss"
        && m["text"] == INSTRUCTION));
    assert!(feed.iter().any(|m| m["direction"] == "inbound"
        && m["employee_id"] == "emp_ming"
        && m["kind"] == "decision"));
    assert!(feed.iter().any(|m| m["direction"] == "outbound"
        && m["employee_id"] == "emp_ming"
        && m["kind"] == "card"
        && m["delivered"] == true));

    // --- An assignee who is on no connected channel: say so, do not pretend ---
    // 美玲 has no LINE account bound and the simulator is off, so there is nowhere to
    // send her card. The task still parks durably; the boss is told on LINE.
    let to_lin = line_text_event(LINE_BOSS, "請美玲整理合約範本");
    assert_eq!(post_line_webhook(&app, &line, to_lin).await, StatusCode::OK);
    eventually("the boss to be told the card was not delivered", || async {
        stub.pushed_to(LINE_BOSS).iter().any(|m| {
            m["text"]
                .as_str()
                .is_some_and(|t| t.contains("未能送達林美玲"))
        })
    })
    .await;
    let lin_task = wait_for_status(&app, "AwaitingApproval").await;
    assert_eq!(lin_task["assignee_id"], "emp_lin");
    let trail = h
        .trail(lin_task["task_id"].as_str().expect("task id"))
        .await;
    let requested = trail
        .iter()
        .find(|r| r.action_type == "APPROVAL_REQUESTED")
        .expect("approval request is audited");
    assert_eq!(requested.status, "ERROR");
    assert_eq!(detail(requested)["card_delivered"], false);
    assert_eq!(detail(requested)["channel"], Value::Null);
    assert!(stub.pushes().iter().all(|push| push["to"] != LINE_LIN));

    // --- A LINE account nobody has bound yet is told its id, on LINE ---
    let stranger = line_text_event("Ustranger", "hello");
    assert_eq!(
        post_line_webhook(&app, &line, stranger).await,
        StatusCode::OK
    );
    eventually("the stranger to get the binding hint", || async {
        !stub.pushed_to("Ustranger").is_empty()
    })
    .await;
    let hint = stub.pushed_to("Ustranger")[0]["text"]
        .as_str()
        .expect("text")
        .to_string();
    assert!(
        hint.contains("通道：line") && hint.contains("使用者 ID：Ustranger"),
        "{hint}"
    );
}

// ---------------------------------------------------------------------------
// Channels: a second platform plugs in without touching core or agents
// ---------------------------------------------------------------------------

const TEAMCHAT_TOKEN: &str = "teamchat-shared-secret";

/// A made-up messaging platform, defined entirely in this test file to prove that a
/// new channel is an adapter and nothing else. It deliberately shares nothing with
/// LINE: its own user ids, a shared-token header instead of an HMAC signature, its own
/// inbound payload, its own card markup, a handshake that expects a body back, and
/// structured button callbacks instead of an encoded string.
#[derive(Default)]
struct TeamChat {
    sent: Mutex<Vec<(String, Value)>>,
}

impl TeamChat {
    fn record(&self, user_id: &str, message: Value) {
        self.sent
            .lock()
            .expect("lock")
            .push((user_id.to_string(), message));
    }

    /// What this platform was asked to show one of its users, in order.
    fn sent_to(&self, user_id: &str) -> Vec<Value> {
        self.sent
            .lock()
            .expect("lock")
            .iter()
            .filter(|(to, _)| to == user_id)
            .map(|(_, message)| message.clone())
            .collect()
    }
}

#[async_trait]
impl MessagingChannel for TeamChat {
    fn id(&self) -> ChannelId {
        ChannelId::new("teamchat")
    }

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError> {
        self.record(user_id, json!({ "kind": "plain", "body": text }));
        Ok(())
    }

    async fn send_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError> {
        let blocks = match card {
            OutboundCard::Approval(card) => json!({
                "kind": "blocks",
                "title": format!("待核准：{}", card.objective),
                "from": card.requester_name,
                "lines": card.prep_findings,
                "plan": card.proposed_actions.iter().map(|a| a.summary.clone()).collect::<Vec<_>>(),
                "buttons": [
                    { "label": ApprovalDecision::Approve.label_zh(),
                      "callback": { "decision": "approve", "task": card.task_id } },
                    { "label": ApprovalDecision::Reject.label_zh(),
                      "callback": { "decision": "reject", "task": card.task_id } },
                ],
            }),
            OutboundCard::CompletionReport(card) => json!({
                "kind": "blocks",
                "title": format!("結案：{}", card.objective),
                "status": card.status.as_str(),
                "by": card.assignee_name,
                "summary": card.summary,
                "buttons": [],
            }),
        };
        self.record(user_id, blocks);
        Ok(())
    }
    // No voice messages on this platform: `download_audio` keeps its default.
}

#[async_trait]
impl WebhookReceiver for TeamChat {
    async fn receive(
        &self,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<WebhookOutcome, ChannelError> {
        let token = headers
            .get("x-teamchat-token")
            .and_then(|value| value.to_str().ok());
        if token != Some(TEAMCHAT_TOKEN) {
            return Err(ChannelError::Unauthorized("bad x-teamchat-token".into()));
        }
        let payload: Value = serde_json::from_slice(body)
            .map_err(|error| ChannelError::InvalidPayload(error.to_string()))?;

        // Endpoint verification handshake: echo the challenge back.
        if let Some(challenge) = payload["challenge"].as_str() {
            return Ok(WebhookOutcome {
                events: Vec::new(),
                reply: Some(WebhookReply {
                    content_type: "text/plain".to_string(),
                    body: challenge.to_string(),
                }),
            });
        }

        let user = payload["user"]
            .as_str()
            .ok_or_else(|| ChannelError::InvalidPayload("missing user".into()))?;
        let sender = self.address(user);
        let event = if let Some(text) = payload["text"].as_str() {
            NormalizedEvent::text(sender, text)
        } else if let Some(callback) = payload.get("callback") {
            let decision = match callback["decision"].as_str() {
                Some("approve") => ApprovalDecision::Approve,
                Some("reject") => ApprovalDecision::Reject,
                other => {
                    return Err(ChannelError::InvalidPayload(format!(
                        "unknown decision {other:?}"
                    )))
                }
            };
            let task_id = callback["task"].as_str().unwrap_or_default();
            NormalizedEvent::decision(sender, decision, task_id, None)
        } else {
            return Ok(WebhookOutcome::default()); // typing indicators, reactions, ...
        };
        Ok(WebhookOutcome::events(vec![event]))
    }
}

async fn post_teamchat(app: &Router, payload: Value) -> (StatusCode, String) {
    post_raw(
        app,
        "/webhook/teamchat",
        &[("x-teamchat-token", TEAMCHAT_TOKEN)],
        payload.to_string(),
    )
    .await
}

/// The boss and 美玲 are on both platforms, 小明 only on LINE.
const MIXED_CHANNELS: &str = r#"
employees:
  - { employee_id: emp_boss, name: 陳總經理, aliases: [老闆], role: Executive, department: 總經理室,
      channel_identities: { line: Uboss000000000000000000000000001, teamchat: tc-boss } }
  - { employee_id: emp_ming, name: 王小明, aliases: [小明], role: Staff, department: 企業業務部,
      manager_id: emp_boss,
      channel_identities: { line: Uming000000000000000000000000001 },
      allowed_tools: [query_crm_quotes, check_calendar, create_calendar_meeting] }
  - { employee_id: emp_lin, name: 林美玲, aliases: [美玲], role: Staff, department: 法務部,
      manager_id: emp_boss,
      channel_identities: { line: Ulin0000000000000000000000000001, teamchat: tc-lin },
      allowed_tools: [query_contract_templates] }
"#;

#[tokio::test]
async fn a_second_platform_plugs_in_as_an_adapter_and_tasks_cross_channels() {
    let stub = LineApiStub::start().await;
    let line = stub.adapter();
    let teamchat = Arc::new(TeamChat::default());
    let h = Harness::build_with_channels(
        test_config("sqlite::memory:", &[]),
        Arc::new(MockLlmClient::new(StaffScript::Diligent)),
        MIXED_CHANNELS,
        &[],
        // LINE is registered first, i.e. it is the default when nothing is preferred.
        vec![
            ChannelRegistration::with_webhook(line.clone()),
            ChannelRegistration::with_webhook(teamchat.clone()),
        ],
    )
    .await;
    let app = h.app();

    // Both channels are live, each behind the same generic webhook route.
    assert_eq!(
        get_json(&app, "/api/meta").await["channels"],
        json!([
            { "id": "line", "webhook": true, "simulator": false },
            { "id": "teamchat", "webhook": true, "simulator": false },
        ])
    );

    // --- The new platform's own webhook rules, enforced by its adapter alone ---
    let (status, body) = post_teamchat(&app, json!({ "challenge": "abc123" })).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, "abc123"),
        "handshake echo"
    );
    let (status, _) = post(
        &app,
        "/webhook/teamchat",
        &[("x-teamchat-token", "wrong")],
        json!({ "user": "tc-boss", "text": INSTRUCTION }).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // A LINE signature means nothing here, and a TeamChat token means nothing to LINE.
    let line_signed = line_text_event(LINE_MING, "hi");
    let signature = line.sign(line_signed.as_bytes()).expect("signature");
    let (status, _) = post(
        &app,
        "/webhook/teamchat",
        &[("x-line-signature", &signature)],
        line_signed.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = post(
        &app,
        "/webhook/line",
        &[("x-teamchat-token", TEAMCHAT_TOKEN)],
        line_signed,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = post(&app, "/webhook/pager", &[], "{}").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(h.all_tasks().await.is_empty());

    // --- Boss instructs on TeamChat (he is on LINE too, but this is where he is
    // talking); 小明 is only on LINE, so his card goes there ---
    let (status, _) = post_teamchat(&app, json!({ "user": "tc-boss", "text": INSTRUCTION })).await;
    assert_eq!(status, StatusCode::OK);
    let task = wait_for_status(&app, "AwaitingApproval").await;
    let task_id = task["task_id"].as_str().expect("task id").to_string();
    assert_eq!(task["assignee_id"], "emp_ming");
    assert_eq!(
        task["reply_to"],
        json!({ "channel": "teamchat", "user_id": "tc-boss" })
    );
    assert_eq!(
        teamchat.sent_to("tc-boss"),
        vec![json!({ "kind": "plain", "body": ACK_TEXT })]
    );

    let pushes = stub.wait_for_pushes(1).await;
    assert_eq!(pushes[0]["to"], LINE_MING);
    assert_eq!(
        pushes[0]["messages"][0]["type"], "flex",
        "rendered in LINE's markup"
    );
    let buttons = flex_postbacks(&pushes[0]["messages"][0]["contents"]);

    // --- 小明 approves in LINE; the report goes back to the boss on TeamChat ---
    let approve = line_postback_event(LINE_MING, &buttons[0]);
    assert_eq!(
        post_line_webhook(&app, &line, approve).await,
        StatusCode::OK
    );
    wait_for_status(&app, "Completed").await;
    assert_eq!(h.mock_tools.meetings().await.len(), 1);
    eventually("the report to reach the boss on TeamChat", || async {
        teamchat.sent_to("tc-boss").len() >= 2
    })
    .await;
    let report = teamchat.sent_to("tc-boss").remove(1);
    assert_eq!(report["kind"], "blocks", "rendered in TeamChat's markup");
    assert_eq!(report["status"], "Completed");
    assert_eq!(report["by"], "王小明");
    assert!(report["title"]
        .as_str()
        .expect("title")
        .starts_with("結案："));
    // LINE only ever carried 小明's side of the conversation. The boss has a LINE
    // account, and 小明 answered on LINE, yet the report followed the boss back to
    // where he asked: the task's stored reply address, not a guess.
    let pushes = stub.wait_for_pushes(2).await;
    assert!(pushes.iter().all(|push| push["to"] == LINE_MING));
    assert!(stub.pushed_to(LINE_BOSS).is_empty());
    assert_eq!(
        pushes[1]["messages"][0]["text"],
        "✅ 已核准並執行完成，結果已回報陳總經理。"
    );

    let trail = h.trail(&task_id).await;
    let channel_of = |action: &str| {
        trail
            .iter()
            .find(|r| r.action_type == action)
            .map(|r| detail(r)["channel"].clone())
    };
    assert_eq!(channel_of("INSTRUCTION_RECEIVED"), Some(json!("teamchat")));
    assert_eq!(channel_of("APPROVAL_REQUESTED"), Some(json!("line")));
    assert_eq!(channel_of("REPORT_DELIVERED"), Some(json!("teamchat")));

    // --- 美玲 is on both: she is reached on the channel the boss is using ---
    let (status, _) = post_teamchat(
        &app,
        json!({ "user": "tc-boss", "text": "請美玲整理合約範本" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let lin_task = wait_for_status(&app, "AwaitingApproval").await;
    let lin_task_id = lin_task["task_id"].as_str().expect("task id").to_string();
    assert_eq!(lin_task["assignee_id"], "emp_lin");
    eventually("美玲's approval card on TeamChat", || async {
        !teamchat.sent_to("tc-lin").is_empty()
    })
    .await;
    let lin_card = teamchat.sent_to("tc-lin").remove(0);
    assert_eq!(lin_card["from"], "陳總經理");
    assert_eq!(
        lin_card["buttons"][0]["callback"],
        json!({ "decision": "approve", "task": lin_task_id })
    );
    assert!(
        stub.pushes().iter().all(|push| push["to"] != LINE_LIN),
        "LINE is first in the registry, but the requester's channel is preferred"
    );

    // An id is only meaningful on its own channel: 美玲's *LINE* id arriving through
    // TeamChat is a stranger, not 美玲, and decides nothing.
    let (status, _) = post_teamchat(
        &app,
        json!({ "user": LINE_LIN, "callback": { "decision": "approve", "task": lin_task_id } }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    eventually("the impersonation attempt to be audited", || async {
        h.all_audit().await.iter().any(|r| {
            r.action_type == "UNKNOWN_SENDER" && r.actor_id == format!("teamchat:{LINE_LIN}")
        })
    })
    .await;
    assert_eq!(
        h.task(&lin_task_id).await.status,
        TaskStatus::AwaitingApproval
    );

    // She approves through TeamChat's structured callback (no encoded string involved).
    let (status, _) = post_teamchat(
        &app,
        json!({ "user": "tc-lin", "callback": { "decision": "approve", "task": lin_task_id } }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    eventually("美玲's task to complete", || async {
        h.task(&lin_task_id).await.status == TaskStatus::Completed
    })
    .await;
    eventually("the second report on TeamChat", || async {
        teamchat.sent_to("tc-boss").len() >= 4 // ack + report, twice
    })
    .await;

    // --- One transcript across channels, each line mapped back to an employee ---
    let feed = get_json(&app, "/api/simulator/messages").await;
    let seen: HashSet<(String, String)> = feed
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|m| {
            Some((
                m["channel"].as_str()?.to_string(),
                m["employee_id"].as_str()?.to_string(),
            ))
        })
        .collect();
    let expected: HashSet<(String, String)> = [
        ("teamchat", "emp_boss"),
        ("line", "emp_ming"),
        ("teamchat", "emp_lin"),
    ]
    .into_iter()
    .map(|(channel, employee)| (channel.to_string(), employee.to_string()))
    .collect();
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn an_adapter_delivers_structured_decisions_without_the_string_encoding() {
    // Unit-level check of the fake platform's inbound mapping: what reaches the core is
    // the same `NormalizedEvent` shape LINE's postbacks are reduced to.
    let teamchat = TeamChat::default();
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-teamchat-token",
        TEAMCHAT_TOKEN.parse().expect("header value"),
    );
    let body = json!({ "user": "tc-lin", "callback": { "decision": "reject", "task": "t-1" } })
        .to_string();
    let outcome = teamchat
        .receive(&headers, body.as_bytes())
        .await
        .expect("accepted");
    assert_eq!(
        outcome.events,
        vec![NormalizedEvent {
            sender: ChannelAddress::new("teamchat", "tc-lin"),
            payload: EventPayload::Decision {
                decision: ApprovalDecision::Reject,
                task_id: "t-1".into(),
                comment: None,
            },
        }]
    );
    assert!(matches!(
        teamchat.download_audio("m1").await,
        Err(ChannelError::Unsupported(_))
    ));
}
