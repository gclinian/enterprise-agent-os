//! Agents and orchestration: the Supervisor (routing + reporting), the Personal Agent
//! (read-only prep + action drafting), and the durable workflow engine that drives the
//! task state machine. Everything here talks to ports only.

pub mod personal_agent;
pub mod supervisor;
pub mod workflow;

use thiserror::Error;

use crate::core::audit::AuditError;
use crate::core::org::OrgError;
use crate::llm::LlmError;

pub use personal_agent::{PersonalAgent, PrepOutcome};
pub use supervisor::{DispatchPlan, ReportContext, SupervisorAgent};
pub use workflow::{EventOutcome, TaskWorkflowEngine, WorkflowError};

#[derive(Debug, Error)]
pub enum AgentError {
    #[error("the instruction is empty")]
    EmptyInstruction,
    #[error("could not determine who the task is for (model said `{mentioned}`)")]
    AssigneeNotFound { mentioned: String },
    #[error("the instruction mentions several possible assignees: {}", candidates.join(", "))]
    AssigneeAmbiguous { candidates: Vec<String> },
    #[error("`{requester}` may not delegate to `{assignee}` (not in their reporting line)")]
    NotInReportingLine { requester: String, assignee: String },
    #[error("the personal agent did not produce a plan within {0} turns")]
    PrepIncomplete(usize),
    #[error("the model returned unusable output: {0}")]
    InvalidModelOutput(String),
    #[error("tool layer failure: {0}")]
    Tool(String),
    #[error(transparent)]
    Llm(#[from] LlmError),
    #[error(transparent)]
    Org(#[from] OrgError),
    #[error(transparent)]
    Audit(#[from] AuditError),
}

impl AgentError {
    /// What to tell the person who sent the instruction (Traditional Chinese, no
    /// internal details).
    pub fn user_message_zh(&self) -> String {
        match self {
            AgentError::EmptyInstruction => {
                "沒有收到任務內容，請再說一次要交辦的事項。".to_string()
            }
            AgentError::AssigneeNotFound { .. } => {
                "無法判斷這項任務要交辦給哪一位同仁，請在訊息中指明姓名，例如「請小明…」。"
                    .to_string()
            }
            AgentError::AssigneeAmbiguous { candidates } => format!(
                "訊息中提到多位同仁（{}），請指明這項任務由誰負責。",
                candidates.join("、")
            ),
            AgentError::NotInReportingLine { assignee, .. } => {
                format!("{assignee} 不在您的管理範圍內，無法直接交辦任務。")
            }
            AgentError::PrepIncomplete(_) | AgentError::InvalidModelOutput(_) => {
                "助理未能在限定步驟內完成準備，請稍後再試或調整任務說明。".to_string()
            }
            AgentError::Llm(_) => "AI 服務暫時無法使用，請稍後再試。".to_string(),
            AgentError::Tool(_) | AgentError::Org(_) | AgentError::Audit(_) => {
                "系統暫時無法處理這項任務，請稍後再試。".to_string()
            }
        }
    }
}

/// Split free-form findings into clean bullet items: one per non-empty line, with any
/// leading list marker (`•`, `-`, `*`, `・`, `1.`) removed.
pub fn bullet_lines(text: &str) -> Vec<String> {
    text.lines()
        .map(|line| {
            let without_marker = line
                .trim()
                .trim_start_matches(['•', '-', '*', '・', '‧', '–'])
                .trim_start();
            strip_list_number(without_marker).trim().to_string()
        })
        .filter(|line| !line.is_empty())
        .collect()
}

/// Drop a leading `1.` / `2)` / `3、` list number, but leave real numbers ("3.5 倍",
/// "2026 年") alone.
fn strip_list_number(line: &str) -> &str {
    let digits = line.chars().take_while(char::is_ascii_digit).count();
    if digits == 0 {
        return line;
    }
    // ASCII digits are one byte each, so `digits` is also a byte offset.
    let mut rest = line[digits..].chars();
    match rest.next() {
        Some(')') | Some('、') => rest.as_str(),
        Some('.') if rest.as_str().starts_with(char::is_whitespace) => rest.as_str(),
        _ => line,
    }
}

/// Inverse of [`bullet_lines`]: the canonical stored form of prep findings.
pub fn to_bullet_text(items: &[String]) -> String {
    items
        .iter()
        .map(|item| format!("• {item}"))
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bullet_lines_strip_markers_and_blank_lines() {
        let text = "• 大安科技 Q3 報價 120萬\n- 聯絡人：李副總\n\n  * 下週三 14:00 有空\n1. 第一點\n2) 第二點\n3.5 倍成長\n2026 年目標";
        assert_eq!(
            bullet_lines(text),
            vec![
                "大安科技 Q3 報價 120萬",
                "聯絡人：李副總",
                "下週三 14:00 有空",
                "第一點",
                "第二點",
                "3.5 倍成長",
                "2026 年目標",
            ]
        );
        assert!(bullet_lines("  \n").is_empty());
        let items = vec!["a".to_string(), "b".to_string()];
        assert_eq!(to_bullet_text(&items), "• a\n• b");
        assert_eq!(bullet_lines(&to_bullet_text(&items)), items);
    }
}
