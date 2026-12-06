//! `PersonalAgent`: an employee's delegate. Given a task it gathers context with the
//! employee's **read-only** tools, then drafts the write actions it would like to take
//! — and stops. Nothing is written until the employee approves.
//!
//! Safety does not rely on the prompt:
//! * only `ReadOnly` tools are offered to the model as callable functions;
//! * every call still goes through `ToolRegistry::execute` with
//!   `approval_granted: false`, so a model that calls a write tool anyway (or a tool
//!   outside the employee's allow-list) is refused and audited;
//! * drafted actions are validated against the allow-list before they reach a human.

use std::collections::HashSet;
use std::sync::Arc;

use chrono::{FixedOffset, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use super::{bullet_lines, to_bullet_text, AgentError};
use crate::core::audit::{action, status, AuditEvent, AuditLogger};
use crate::core::schemas::{EmployeeProfile, ProposedAction, TaskContract};
use crate::llm::{extract_json_object, ChatMessage, LlmToolSpec, ModelRouter, ModelTier};
use crate::tools::{ToolDefinition, ToolError, ToolExecutionContext, ToolRegistry, ToolRiskLevel};

pub const AGENT_NAME: &str = "PersonalAgent";

/// Hard cap on ReAct turns (model calls) per prep run.
pub const DEFAULT_MAX_TURNS: usize = 5;

/// Tool output larger than this is truncated before it goes back to the model.
const MAX_TOOL_RESULT_CHARS: usize = 6000;

#[derive(Debug, Clone, PartialEq)]
pub struct PrepOutcome {
    /// Bulleted findings in Traditional Chinese (`• ...` per line).
    pub prep_findings: String,
    /// Write actions awaiting human approval.
    pub proposed_actions: Vec<ProposedAction>,
    pub turns_used: usize,
}

#[derive(Clone)]
pub struct PersonalAgent {
    router: Arc<ModelRouter>,
    tools: Arc<ToolRegistry>,
    audit: Arc<AuditLogger>,
    max_turns: usize,
}

impl PersonalAgent {
    pub fn new(
        router: Arc<ModelRouter>,
        tools: Arc<ToolRegistry>,
        audit: Arc<AuditLogger>,
    ) -> Self {
        Self {
            router,
            tools,
            audit,
            max_turns: DEFAULT_MAX_TURNS,
        }
    }

    pub fn with_max_turns(mut self, max_turns: usize) -> Self {
        self.max_turns = max_turns.max(1);
        self
    }

    /// Bounded ReAct loop: think → call read-only tools → observe, until the model
    /// returns its findings and proposed actions as JSON.
    pub async fn prepare(
        &self,
        task: &TaskContract,
        assignee: &EmployeeProfile,
        requester: &EmployeeProfile,
    ) -> Result<PrepOutcome, AgentError> {
        // Strictly the assignee's own permissions, and no approval: this context can
        // read what the employee can read and write nothing at all.
        let ctx = ToolExecutionContext {
            actor_id: assignee.employee_id.clone(),
            on_behalf_of_id: requester.employee_id.clone(),
            allowed_tools: assignee
                .allowed_tools
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            task_id: task.task_id.clone(),
            approval_granted: false,
            agent_name: AGENT_NAME.to_string(),
        };

        let (read_tools, write_tools): (Vec<ToolDefinition>, Vec<ToolDefinition>) = self
            .tools
            .definitions_for(&ctx.allowed_tools)
            .into_iter()
            .partition(|tool| tool.risk_level == ToolRiskLevel::ReadOnly);
        let callable: Vec<LlmToolSpec> = read_tools
            .iter()
            .map(|tool| LlmToolSpec {
                name: tool.name.clone(),
                description: tool.description.clone(),
                parameters: tool.parameters_schema.clone(),
            })
            .collect();

        let mut messages = vec![
            ChatMessage::system(system_prompt(
                assignee,
                requester,
                &read_tools,
                &write_tools,
            )),
            ChatMessage::user(format!("任務目標：{}", task.objective)),
        ];

        for turn in 1..=self.max_turns {
            // On the final turn no tools are offered, which forces an answer.
            let final_turn = turn == self.max_turns;
            let offered: &[LlmToolSpec] = if final_turn { &[] } else { &callable };
            if final_turn && turn > 1 {
                messages.push(ChatMessage::user(
                    "已達工具使用次數上限。請立即根據目前掌握的資訊輸出最終的 JSON 物件。",
                ));
            }

            // JSON mode is not requested here: several providers reject it together
            // with tool calling. The output contract is enforced by parsing instead.
            let response = self
                .router
                .chat(ModelTier::Staff, &messages, offered, false)
                .await?;

            if !response.tool_calls.is_empty() {
                messages.push(ChatMessage::assistant_tool_calls(
                    response.content.clone(),
                    response.tool_calls.clone(),
                ));
                for call in &response.tool_calls {
                    let observation = match self
                        .tools
                        .execute(&ctx, &call.name, call.arguments.clone())
                        .await
                    {
                        Ok(result) => result.to_string(),
                        // An unauditable call aborts the run: no trace, no work.
                        Err(ToolError::Audit(reason)) => return Err(AgentError::Tool(reason)),
                        // Denials and tool failures are shown to the model so it can
                        // adapt (and say so in its findings) instead of crashing the task.
                        Err(error) => json!({ "error": error.to_string() }).to_string(),
                    };
                    messages.push(ChatMessage::tool_result(
                        &call.id,
                        truncate(&observation, MAX_TOOL_RESULT_CHARS),
                    ));
                }
                continue;
            }

            let content = response.content.unwrap_or_default();
            match parse_final_answer(&content) {
                Some((findings, drafts)) => {
                    let proposed_actions = self.vet_proposals(&ctx, &write_tools, drafts).await;
                    return Ok(PrepOutcome {
                        prep_findings: to_bullet_text(&findings),
                        proposed_actions,
                        turns_used: turn,
                    });
                }
                None => {
                    messages.push(ChatMessage::assistant(content));
                    messages.push(ChatMessage::user(
                        "輸出格式不正確。請只輸出一個 JSON 物件，包含 prep_findings（字串陣列）與 proposed_actions（陣列），不要有其他文字。",
                    ));
                }
            }
        }

        Err(AgentError::PrepIncomplete(self.max_turns))
    }

    /// Keep only drafts that name a write tool the assignee may use and that carry the
    /// tool's required arguments. Everything else is dropped and audited, so a human is
    /// never asked to approve something that could not legally run.
    async fn vet_proposals(
        &self,
        ctx: &ToolExecutionContext,
        write_tools: &[ToolDefinition],
        drafts: Vec<DraftAction>,
    ) -> Vec<ProposedAction> {
        let mut accepted = Vec::new();
        for draft in drafts {
            let rejection = match write_tools.iter().find(|tool| tool.name == draft.tool_name) {
                None => Some("not an approval-gated tool this employee may use".to_string()),
                Some(definition) => ToolRegistry::validate_arguments(definition, &draft.arguments)
                    .err()
                    .map(|error| error.to_string()),
            };
            match rejection {
                None => accepted.push(ProposedAction {
                    action_id: format!("act_{}", &Uuid::new_v4().simple().to_string()[..8]),
                    human_summary: draft
                        .human_summary
                        .unwrap_or_else(|| format!("執行 {}", draft.tool_name)),
                    tool_name: draft.tool_name,
                    arguments: draft.arguments,
                }),
                Some(reason) => {
                    self.audit
                        .record_best_effort(
                            AuditEvent::new(
                                &ctx.task_id,
                                &ctx.actor_id,
                                &ctx.on_behalf_of_id,
                                AGENT_NAME,
                                action::PROPOSED_ACTION_DISCARDED,
                            )
                            .tool(&draft.tool_name)
                            .status(status::DENIED)
                            .detail(json!({ "arguments": draft.arguments, "reason": reason })),
                        )
                        .await;
                }
            }
        }
        accepted
    }
}

struct DraftAction {
    tool_name: String,
    arguments: Value,
    human_summary: Option<String>,
}

/// Parse the model's final message. Returns `None` when it is not the agreed JSON
/// contract, which triggers one corrective turn.
fn parse_final_answer(content: &str) -> Option<(Vec<String>, Vec<DraftAction>)> {
    let value = extract_json_object(content)?;
    let findings = match value.get("prep_findings")? {
        Value::Array(items) => items
            .iter()
            .filter_map(Value::as_str)
            .flat_map(bullet_lines)
            .collect(),
        Value::String(text) => bullet_lines(text),
        _ => return None,
    };

    let drafts = value
        .get("proposed_actions")
        .and_then(Value::as_array)
        .map(|actions| {
            actions
                .iter()
                .filter_map(|action| {
                    let tool_name = action.get("tool_name")?.as_str()?.trim();
                    if tool_name.is_empty() {
                        return None;
                    }
                    Some(DraftAction {
                        tool_name: tool_name.to_string(),
                        arguments: action
                            .get("arguments")
                            .cloned()
                            .unwrap_or_else(|| json!({})),
                        human_summary: action
                            .get("human_summary")
                            .and_then(Value::as_str)
                            .map(|summary| summary.trim().to_string())
                            .filter(|summary| !summary.is_empty()),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    Some((findings, drafts))
}

fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(max_chars).collect();
    clipped.push_str("…[truncated]");
    clipped
}

fn today_in_taipei() -> String {
    let now = Utc::now();
    match FixedOffset::east_opt(8 * 3600) {
        Some(taipei) => now
            .with_timezone(&taipei)
            .format("%Y-%m-%d（%a）")
            .to_string(),
        None => now.format("%Y-%m-%d").to_string(),
    }
}

fn describe_tools(tools: &[ToolDefinition]) -> String {
    if tools.is_empty() {
        return "（無）".to_string();
    }
    tools
        .iter()
        .map(|tool| {
            format!(
                "- {}：{}\n  參數 JSON Schema：{}",
                tool.name, tool.description, tool.parameters_schema
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn system_prompt(
    assignee: &EmployeeProfile,
    requester: &EmployeeProfile,
    read_tools: &[ToolDefinition],
    write_tools: &[ToolDefinition],
) -> String {
    let read_names = if read_tools.is_empty() {
        "（無）".to_string()
    } else {
        read_tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>()
            .join("、")
    };
    format!(
        "你是「{assignee_name}」（employee_id: {assignee_id}，{department}）的個人 AI 助理（Personal Agent）。\n\
主管「{requester_name}」交辦了一項任務給{assignee_name}，你要先替他做好準備工作。\n\n\
工作方式：\n\
1. 準備階段（唯讀）：呼叫你被授權的唯讀工具蒐集完成任務所需的資訊。可呼叫的唯讀工具：{read_names}。\n\
2. 草擬動作：根據蒐集到的資訊，草擬需要{assignee_name}本人核准後才會執行的寫入動作。\n\
   你不能自己執行寫入工具，只能提案；系統會在{assignee_name}核准後代為執行。\n\n\
可提案的寫入工具（僅供草擬，不可直接呼叫）：\n{write_tools}\n\n\
今天日期（台北時間）：{today}\n\n\
蒐集完資訊後，只輸出一個 JSON 物件（不要 Markdown、不要其他文字）：\n\
{{\"prep_findings\": [\"重點一\", \"重點二\"], \
\"proposed_actions\": [{{\"tool_name\": \"寫入工具名稱\", \"arguments\": {{}}, \"human_summary\": \"給核准者看的一句話摘要\"}}]}}\n\n\
規則：\n\
- 全部使用繁體中文。\n\
- prep_findings 只能根據工具實際回傳的內容，不可捏造；若工具回傳錯誤或權限不足，請如實寫入 prep_findings。\n\
- proposed_actions 只能使用上方列出的寫入工具，arguments 必須符合該工具的 JSON Schema，並採用工具查到的實際資料（例如行事曆回傳的空檔）。\n\
- 若任務不需要任何寫入動作，proposed_actions 為空陣列。",
        assignee_name = assignee.name,
        assignee_id = assignee.employee_id,
        department = assignee.department,
        requester_name = requester.name,
        read_names = read_names,
        write_tools = describe_tools(write_tools),
        today = today_in_taipei(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_findings_as_array_or_string() {
        let (findings, drafts) = parse_final_answer(
            r#"```json
            {"prep_findings": ["報價 120萬", "- 聯絡人李副總"],
             "proposed_actions": [
               {"tool_name": "create_calendar_meeting", "arguments": {"title": "會議"}, "human_summary": " 建立會議 "},
               {"tool_name": "", "arguments": {}},
               {"arguments": {}}
             ]}
            ```"#,
        )
        .expect("valid contract");
        assert_eq!(findings, vec!["報價 120萬", "聯絡人李副總"]);
        assert_eq!(drafts.len(), 1, "drafts without a tool name are dropped");
        assert_eq!(drafts[0].tool_name, "create_calendar_meeting");
        assert_eq!(drafts[0].human_summary.as_deref(), Some("建立會議"));

        let (findings, drafts) =
            parse_final_answer(r#"{"prep_findings": "• 第一點\n• 第二點"}"#).expect("valid");
        assert_eq!(findings, vec!["第一點", "第二點"]);
        assert!(drafts.is_empty());
    }

    #[test]
    fn rejects_output_that_breaks_the_contract() {
        assert!(parse_final_answer("我查好了，報價是 120 萬。").is_none());
        assert!(parse_final_answer(r#"{"proposed_actions": []}"#).is_none());
        assert!(parse_final_answer(r#"{"prep_findings": 42}"#).is_none());
    }

    #[test]
    fn truncation_is_char_safe() {
        assert_eq!(truncate("短", 10), "短");
        let clipped = truncate(&"字".repeat(20), 5);
        assert!(clipped.starts_with("字字字字字…"));
    }
}
