//! `OfflineDemoLlmClient`: a deterministic, rule-based stand-in for a real model.
//!
//! It exists for exactly one reason: `cargo run` with **no API key** should still give
//! a working end-to-end demo (dispatch → prep → approval card → execution → report).
//! It is selected only when `LLM_API_KEY` is empty, and the dashboard labels it loudly.
//!
//! It is a script, not intelligence: it recognises the bundled mock data (the two demo
//! clients, the calendar and contract tools) and nothing else. One behaviour is
//! deliberately "badly behaved": when an instruction mentions a client quote it always
//! *attempts* `query_crm_quotes`, even if that tool was not offered to it. For an
//! employee without CRM access this exercises the registry's deny path, so the demo
//! shows a real `PERMISSION_DENIED` audit row instead of a polite refusal.

use std::collections::HashMap;

use async_trait::async_trait;
use serde_json::{json, Value};

use super::client::{
    ChatMessage, ChatRole, LlmClient, LlmError, LlmResponse, LlmToolCall, LlmToolSpec,
};

const KNOWN_CLIENTS: [&str; 2] = ["大安科技", "信義雲端"];
const MEETING_KEYWORDS: [&str; 6] = ["會議", "開會", "約", "行事曆", "拜訪", "時間"];

#[derive(Debug, Default, Clone, Copy)]
pub struct OfflineDemoLlmClient;

impl OfflineDemoLlmClient {
    pub fn new() -> Self {
        Self
    }
}

fn text_response(content: String) -> LlmResponse {
    LlmResponse {
        content: Some(content),
        tool_calls: Vec::new(),
        finish_reason: Some("stop".to_string()),
    }
}

fn first_content(messages: &[ChatMessage], role: ChatRole) -> &str {
    messages
        .iter()
        .find(|m| m.role == role)
        .and_then(|m| m.content.as_deref())
        .unwrap_or("")
}

fn last_content(messages: &[ChatMessage], role: ChatRole) -> &str {
    messages
        .iter()
        .rev()
        .find(|m| m.role == role)
        .and_then(|m| m.content.as_deref())
        .unwrap_or("")
}

/// Reads the `employee_id: <id>` marker the Personal Agent puts in its system prompt.
fn employee_id_from(system: &str) -> Option<String> {
    const MARKER: &str = "employee_id: ";
    let start = system.find(MARKER)? + MARKER.len();
    let id: String = system[start..]
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .collect();
    (!id.is_empty()).then_some(id)
}

fn mentions_meeting(objective: &str) -> bool {
    MEETING_KEYWORDS.iter().any(|k| objective.contains(k))
}

fn plan_tool_calls(objective: &str, system: &str, tools: &[LlmToolSpec]) -> Vec<LlmToolCall> {
    let offered = |name: &str| tools.iter().any(|t| t.name == name);
    let mut calls = Vec::new();
    let mut push = |name: &str, arguments: Value| {
        calls.push(LlmToolCall {
            id: format!("offline_call_{}", calls.len() + 1),
            name: name.to_string(),
            arguments,
            extra_content: None,
        });
    };

    // Deliberately not gated on `offered` — see module docs.
    if let Some(client) = KNOWN_CLIENTS.iter().find(|c| objective.contains(**c)) {
        push("query_crm_quotes", json!({ "client_name": client }));
    }
    if offered("check_calendar") && mentions_meeting(objective) {
        if let Some(employee_id) = employee_id_from(system) {
            push(
                "check_calendar",
                json!({ "employee_id": employee_id, "date_range": "下週" }),
            );
        }
    }
    if offered("query_contract_templates") {
        let keyword = if objective.to_uppercase().contains("SLA") {
            "SLA"
        } else if objective.to_uppercase().contains("NDA") || objective.contains("保密") {
            "NDA"
        } else {
            ""
        };
        push("query_contract_templates", json!({ "keyword": keyword }));
    }
    calls
}

struct Gathered {
    findings: Vec<String>,
    client: Option<String>,
    contact: Option<String>,
    period: Option<String>,
    needs_sla: bool,
    first_slot: Option<String>,
}

fn digest_tool_results(messages: &[ChatMessage]) -> Gathered {
    let call_names: HashMap<&str, &str> = messages
        .iter()
        .flat_map(|m| m.tool_calls.iter())
        .map(|call| (call.id.as_str(), call.name.as_str()))
        .collect();

    let mut gathered = Gathered {
        findings: Vec::new(),
        client: None,
        contact: None,
        period: None,
        needs_sla: false,
        first_slot: None,
    };

    for message in messages.iter().filter(|m| m.role == ChatRole::Tool) {
        let name = message
            .tool_call_id
            .as_deref()
            .and_then(|id| call_names.get(id).copied())
            .unwrap_or("tool");
        let result: Value = message
            .content
            .as_deref()
            .and_then(|c| serde_json::from_str(c).ok())
            .unwrap_or(Value::Null);

        if let Some(error) = result.get("error").and_then(Value::as_str) {
            gathered
                .findings
                .push(if error.contains("permission denied") {
                    format!("⚠️ 權限不足，無法使用 {name}（不在此員工的工具授權範圍內）")
                } else {
                    format!("⚠️ 無法使用 {name}：{error}")
                });
            continue;
        }

        match name {
            "query_crm_quotes" => {
                let matches = result["matches"].as_array().cloned().unwrap_or_default();
                if matches.is_empty() {
                    let message = result["message"].as_str().unwrap_or("CRM 查無相關報價紀錄");
                    gathered.findings.push(message.to_string());
                }
                for quote in &matches {
                    let field = |key: &str| quote[key].as_str().unwrap_or("").to_string();
                    let mut line = format!(
                        "{} {} 報價 {}（{}），聯絡人：{}",
                        field("client_name"),
                        field("period"),
                        field("amount_display"),
                        field("status"),
                        field("contact")
                    );
                    if let Some(notes) = quote["notes"].as_str() {
                        line.push_str(&format!("；備註：{notes}"));
                        gathered.needs_sla |= notes.to_uppercase().contains("SLA");
                    }
                    gathered.findings.push(line);
                    gathered.client.get_or_insert(field("client_name"));
                    gathered.contact.get_or_insert(field("contact"));
                    gathered.period.get_or_insert(field("period"));
                }
            }
            "check_calendar" => {
                let slots: Vec<&str> = result["available_slots"]
                    .as_array()
                    .map(|slots| slots.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                if slots.is_empty() {
                    gathered
                        .findings
                        .push("行事曆在查詢範圍內沒有可用空檔".to_string());
                } else {
                    gathered
                        .findings
                        .push(format!("行事曆可用空檔：{}", slots.join("、")));
                    gathered.first_slot = slots.first().map(|s| s.to_string());
                }
            }
            "query_contract_templates" => {
                let names: Vec<&str> = result["templates"]
                    .as_array()
                    .map(|t| t.iter().filter_map(|t| t["name"].as_str()).collect())
                    .unwrap_or_default();
                if names.is_empty() {
                    gathered
                        .findings
                        .push("合約範本庫查無符合的範本".to_string());
                } else {
                    gathered
                        .findings
                        .push(format!("可用合約範本：{}", names.join("、")));
                }
            }
            other => gathered.findings.push(format!("{other} 回傳：{result}")),
        }
    }
    gathered
}

fn final_prep_answer(objective: &str, system: &str, messages: &[ChatMessage]) -> String {
    let mut gathered = digest_tool_results(messages);
    if gathered.findings.is_empty() {
        gathered
            .findings
            .push("沒有可用的唯讀工具可蒐集資料，僅依任務內容整理。".to_string());
    }

    let mut proposed_actions = Vec::new();
    // The system prompt lists a write tool only if the employee is allowed to propose it.
    let may_propose_meeting = system.contains("create_calendar_meeting");
    if let (true, true, Some(slot)) = (
        may_propose_meeting,
        mentions_meeting(objective),
        gathered.first_slot.clone(),
    ) {
        let counterpart = format!(
            "{}{}",
            gathered.client.clone().unwrap_or_default(),
            gathered.contact.clone().unwrap_or_default()
        );
        let topic = match (&gathered.period, gathered.needs_sla) {
            (Some(period), true) => format!("確認 {period} 報價與 SLA 條款"),
            (Some(period), false) => format!("確認 {period} 報價"),
            (None, _) => "任務討論".to_string(),
        };
        let title = if counterpart.is_empty() {
            topic
        } else {
            format!("與{counterpart}{topic}")
        };
        let attendees: Vec<String> = gathered.contact.iter().cloned().collect();
        proposed_actions.push(json!({
            "tool_name": "create_calendar_meeting",
            "arguments": {
                "employee_id": employee_id_from(system).unwrap_or_default(),
                "title": title,
                "time_slot": slot,
                "attendees": attendees,
            },
            "human_summary": format!("建立會議「{title}」（{slot}）"),
        }));
    }

    json!({ "prep_findings": gathered.findings, "proposed_actions": proposed_actions }).to_string()
}

fn executive_summary(payload: &str) -> String {
    let Ok(context) = serde_json::from_str::<Value>(payload) else {
        return "任務已處理完畢，詳細內容請見下方紀錄。".to_string();
    };
    let field = |key: &str| context[key].as_str().unwrap_or("").to_string();
    let (assignee, objective) = (field("assignee_name"), field("objective"));
    match context["status"].as_str().unwrap_or("") {
        "Completed" => {
            let executed: Vec<&str> = context["executed_actions"]
                .as_array()
                .map(|actions| {
                    actions
                        .iter()
                        .filter_map(|a| a["human_summary"].as_str())
                        .collect()
                })
                .unwrap_or_default();
            if executed.is_empty() {
                format!("{assignee}已確認並完成「{objective}」，本次無需執行寫入動作。")
            } else {
                format!(
                    "{assignee}已核准並完成「{objective}」。已執行：{}。",
                    executed.join("；")
                )
            }
        }
        "Rejected" => {
            let comment = context["reject_comment"]
                .as_str()
                .map(|c| format!("退回原因：{c}。"))
                .unwrap_or_default();
            format!("{assignee}已退回「{objective}」，未執行任何寫入動作。{comment}")
        }
        _ => format!("「{objective}」未能完成，{assignee}核准後的動作執行失敗，請查看稽核紀錄。"),
    }
}

#[async_trait]
impl LlmClient for OfflineDemoLlmClient {
    async fn chat_completion(
        &self,
        _model: &str,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Result<LlmResponse, LlmError> {
        let system = first_content(messages, ChatRole::System);

        // Supervisor intent parsing: leave the assignee blank so the Supervisor falls
        // back to matching names/aliases from the Org Directory in the instruction.
        if json_mode {
            let instruction = last_content(messages, ChatRole::User).trim();
            return Ok(text_response(
                json!({ "assignee_id": null, "assignee_name": "", "objective": instruction })
                    .to_string(),
            ));
        }

        // Personal Agent prep loop (its prompt defines the `proposed_actions` contract).
        if system.contains("proposed_actions") {
            let objective = first_content(messages, ChatRole::User);
            let already_called_tools = messages.iter().any(|m| !m.tool_calls.is_empty());
            if !already_called_tools {
                let calls = plan_tool_calls(objective, system, tools);
                if !calls.is_empty() {
                    return Ok(LlmResponse {
                        content: None,
                        tool_calls: calls,
                        finish_reason: Some("tool_calls".to_string()),
                    });
                }
            }
            return Ok(text_response(final_prep_answer(
                objective, system, messages,
            )));
        }

        // Supervisor executive summary.
        Ok(text_response(executive_summary(last_content(
            messages,
            ChatRole::User,
        ))))
    }

    async fn transcribe_audio(
        &self,
        _audio_bytes: Vec<u8>,
        _filename: &str,
    ) -> Result<String, LlmError> {
        Err(LlmError::Unsupported(
            "the offline demo LLM cannot transcribe audio; set LLM_API_KEY to enable speech-to-text"
                .to_string(),
        ))
    }
}
