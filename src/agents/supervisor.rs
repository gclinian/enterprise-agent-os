//! `SupervisorAgent`: turns a manager's natural-language instruction into a routed
//! `TaskContract`, and turns a finished task back into an executive summary.
//!
//! The Supervisor only *reasons* (LLM + Org Directory). Persisting the contract and
//! messaging people is the workflow engine's job, which keeps this agent free of side
//! effects and trivially testable.

use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use super::AgentError;
use crate::core::org::OrgDirectory;
use crate::core::schemas::{EmployeeProfile, TaskContract, TaskStatus};
use crate::llm::{extract_json_object, ChatMessage, ModelRouter, ModelTier};

pub const AGENT_NAME: &str = "SupervisorAgent";

/// The routed task plus the resolved assignee.
#[derive(Debug, Clone)]
pub struct DispatchPlan {
    pub task: TaskContract,
    pub assignee: EmployeeProfile,
}

/// Everything the Supervisor needs to write the closing report.
#[derive(Debug, Clone, Serialize)]
pub struct ReportContext {
    pub requester_name: String,
    pub assignee_name: String,
    pub objective: String,
    pub status: TaskStatus,
    pub prep_findings: Option<String>,
    pub executed_actions: Vec<Value>,
    pub reject_comment: Option<String>,
}

#[derive(Clone)]
pub struct SupervisorAgent {
    router: Arc<ModelRouter>,
    org: Arc<dyn OrgDirectory>,
}

impl SupervisorAgent {
    pub fn new(router: Arc<ModelRouter>, org: Arc<dyn OrgDirectory>) -> Self {
        Self { router, org }
    }

    /// Parse `instruction`, resolve the assignee, and draft a `Dispatched` contract.
    ///
    /// The LLM proposes; the Org Directory decides. An assignee is accepted only if it
    /// resolves to a real employee inside the requester's reporting line, so the model
    /// can neither invent people nor route work across the org chart.
    pub async fn dispatch(
        &self,
        requester: &EmployeeProfile,
        instruction: &str,
        task_id: &str,
    ) -> Result<DispatchPlan, AgentError> {
        let instruction = instruction.trim();
        if instruction.is_empty() {
            return Err(AgentError::EmptyInstruction);
        }

        let candidates = self.delegable_reports(requester).await?;
        let messages = [
            ChatMessage::system(dispatch_system_prompt(requester, &candidates)),
            ChatMessage::user(instruction),
        ];
        let response = self
            .router
            .chat(ModelTier::Supervisor, &messages, &[], true)
            .await?;
        let parsed = response
            .content
            .as_deref()
            .and_then(extract_json_object)
            .ok_or_else(|| {
                AgentError::InvalidModelOutput(
                    "supervisor did not return a JSON object".to_string(),
                )
            })?;

        let text_field = |key: &str| {
            parsed
                .get(key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
        };
        let assignee = self
            .resolve_assignee(
                requester,
                &candidates,
                text_field("assignee_id"),
                text_field("assignee_name"),
                instruction,
            )
            .await?;
        let objective = text_field("objective").unwrap_or(instruction);

        Ok(DispatchPlan {
            task: TaskContract::new_dispatched(
                task_id,
                &requester.employee_id,
                &assignee.employee_id,
                objective,
            ),
            assignee,
        })
    }

    /// Everyone below `requester` in the reporting line.
    async fn delegable_reports(
        &self,
        requester: &EmployeeProfile,
    ) -> Result<Vec<EmployeeProfile>, AgentError> {
        let mut reports = Vec::new();
        for employee in self.org.list_employees().await? {
            if employee.employee_id != requester.employee_id
                && self
                    .org
                    .is_in_reporting_chain(&requester.employee_id, &employee.employee_id)
                    .await?
            {
                reports.push(employee);
            }
        }
        Ok(reports)
    }

    async fn resolve_assignee(
        &self,
        requester: &EmployeeProfile,
        candidates: &[EmployeeProfile],
        model_assignee_id: Option<&str>,
        model_assignee_name: Option<&str>,
        instruction: &str,
    ) -> Result<EmployeeProfile, AgentError> {
        let delegable = |employee: &EmployeeProfile| {
            candidates
                .iter()
                .any(|c| c.employee_id == employee.employee_id)
        };

        // 1. What the model named, verified against the directory.
        let mut named = None;
        if let Some(id) = model_assignee_id {
            named = self.org.get_employee(id).await?;
        }
        if named.is_none() {
            if let Some(name) = model_assignee_name {
                named = self.org.resolve_by_name(name).await?;
            }
        }
        if let Some(employee) = named {
            if delegable(&employee) {
                return Ok(employee);
            }
            if employee.employee_id != requester.employee_id {
                return Err(AgentError::NotInReportingLine {
                    requester: requester.name.clone(),
                    assignee: employee.name,
                });
            }
        }

        // 2. Deterministic fallback: names/aliases literally present in the instruction.
        let mentioned: Vec<EmployeeProfile> = self
            .org
            .find_mentioned(instruction)
            .await?
            .into_iter()
            .filter(|employee| delegable(employee))
            .collect();
        match mentioned.as_slice() {
            [only] => Ok(only.clone()),
            [] => Err(AgentError::AssigneeNotFound {
                mentioned: model_assignee_name.unwrap_or_default().to_string(),
            }),
            several => Err(AgentError::AssigneeAmbiguous {
                candidates: several.iter().map(|e| e.name.clone()).collect(),
            }),
        }
    }

    /// A crisp Traditional Chinese executive summary of a closed task.
    pub async fn synthesize_report(&self, context: &ReportContext) -> Result<String, AgentError> {
        let payload = serde_json::to_string(context)
            .map_err(|e| AgentError::InvalidModelOutput(e.to_string()))?;
        let messages = [
            ChatMessage::system(REPORT_SYSTEM_PROMPT),
            ChatMessage::user(payload),
        ];
        let response = self
            .router
            .chat(ModelTier::Supervisor, &messages, &[], false)
            .await?;
        response
            .content
            .map(|content| content.trim().to_string())
            .filter(|content| !content.is_empty())
            .ok_or_else(|| AgentError::InvalidModelOutput("empty executive summary".to_string()))
    }

    /// Template summary used when the model is unavailable: the report must still go
    /// out, because by then the approved actions have already been executed.
    pub fn fallback_report(context: &ReportContext) -> String {
        let executed = context.executed_actions.len();
        match context.status {
            TaskStatus::Completed if executed == 0 => format!(
                "{}已確認並完成「{}」，本次無需執行寫入動作。",
                context.assignee_name, context.objective
            ),
            TaskStatus::Completed => format!(
                "{}已核准並完成「{}」，共執行 {} 項動作。",
                context.assignee_name, context.objective, executed
            ),
            TaskStatus::Rejected => {
                let reason = context
                    .reject_comment
                    .as_deref()
                    .map(|comment| format!("退回原因：{comment}。"))
                    .unwrap_or_default();
                format!(
                    "{}已退回「{}」，未執行任何寫入動作。{}",
                    context.assignee_name, context.objective, reason
                )
            }
            _ => format!(
                "「{}」未能完成（{}），請查看稽核紀錄。",
                context.objective,
                context.status.label_zh()
            ),
        }
    }
}

const REPORT_SYSTEM_PROMPT: &str =
    "你是企業多代理系統的 Supervisor Agent，負責向交辦任務的主管回報結果。\n\
使用者訊息是一份 JSON，內含任務目標、負責人、最終狀態（Completed / Rejected / Failed）、\
助理的準備發現、已執行的動作與結果，以及退回原因（若有）。\n\
請用繁體中文寫出 2 到 3 句、不超過 120 字的結案摘要，讓主管一眼看懂：誰處理了什麼、\
關鍵發現、實際執行了哪些動作（或為何沒有執行）。\n\
只能根據 JSON 內容陳述，不可捏造；不要使用 Markdown、條列或表情符號。";

fn dispatch_system_prompt(requester: &EmployeeProfile, candidates: &[EmployeeProfile]) -> String {
    let roster = if candidates.is_empty() {
        "（此主管目前沒有可交辦的下屬）".to_string()
    } else {
        candidates
            .iter()
            .map(|employee| {
                format!(
                    "- employee_id: {}｜姓名: {}｜別名: {}｜部門: {}",
                    employee.employee_id,
                    employee.name,
                    if employee.aliases.is_empty() {
                        "無".to_string()
                    } else {
                        employee.aliases.join("、")
                    },
                    employee.department
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    format!(
        "你是企業多代理系統的 Supervisor Agent。主管「{requester_name}」會用自然語言交辦任務，\
你要解析出「交辦給誰」以及「明確的任務目標」。\n\n\
可交辦的下屬名冊：\n{roster}\n\n\
只輸出一個 JSON 物件，格式如下：\n\
{{\"assignee_id\": \"名冊中的 employee_id，無法判斷時為 null\", \
\"assignee_name\": \"主管在訊息中提到的人名或稱呼\", \
\"objective\": \"以繁體中文改寫的明確任務目標\"}}\n\n\
規則：\n\
1. assignee_id 只能是名冊中的 employee_id，不可自行創造。\n\
2. objective 要保留客戶名稱、聯絡人、事項與期限等關鍵資訊，去掉對下屬的稱呼與客套語。\n\
3. 不要輸出 JSON 以外的任何文字。",
        requester_name = requester.name,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(status: TaskStatus) -> ReportContext {
        ReportContext {
            requester_name: "陳總經理".into(),
            assignee_name: "王小明".into(),
            objective: "確認報價".into(),
            status,
            prep_findings: None,
            executed_actions: vec![serde_json::json!({"status": "success"})],
            reject_comment: Some("時間不合".into()),
        }
    }

    #[test]
    fn fallback_report_covers_every_terminal_status() {
        assert_eq!(
            SupervisorAgent::fallback_report(&context(TaskStatus::Completed)),
            "王小明已核准並完成「確認報價」，共執行 1 項動作。"
        );
        assert_eq!(
            SupervisorAgent::fallback_report(&context(TaskStatus::Rejected)),
            "王小明已退回「確認報價」，未執行任何寫入動作。退回原因：時間不合。"
        );
        assert!(
            SupervisorAgent::fallback_report(&context(TaskStatus::Failed)).contains("執行失敗")
        );
    }

    #[test]
    fn dispatch_prompt_lists_only_the_given_roster() {
        let boss = EmployeeProfile {
            employee_id: "emp_boss".into(),
            name: "陳總經理".into(),
            aliases: vec![],
            role: crate::core::schemas::EmployeeRole::Executive,
            department: "總經理室".into(),
            manager_id: None,
            channel_identities: [(
                crate::core::schemas::ChannelId::new("chat"),
                "U-boss".to_string(),
            )]
            .into_iter()
            .collect(),
            allowed_tools: vec![],
        };
        let ming = EmployeeProfile {
            employee_id: "emp_ming".into(),
            name: "王小明".into(),
            aliases: vec!["小明".into(), "Ming".into()],
            role: crate::core::schemas::EmployeeRole::Staff,
            department: "企業業務部".into(),
            manager_id: Some("emp_boss".into()),
            channel_identities: [(
                crate::core::schemas::ChannelId::new("chat"),
                "U-ming".to_string(),
            )]
            .into_iter()
            .collect(),
            allowed_tools: vec!["query_crm_quotes".into()],
        };
        let prompt = dispatch_system_prompt(&boss, &[ming]);
        assert!(prompt
            .contains("employee_id: emp_ming｜姓名: 王小明｜別名: 小明、Ming｜部門: 企業業務部"));
        assert!(prompt.contains("\"assignee_id\""));
        // Channel identities and tool permissions are never sent to the model.
        assert!(!prompt.contains("U-ming"));
        assert!(!prompt.contains("chat"));
        assert!(!prompt.contains("query_crm_quotes"));
    }
}
