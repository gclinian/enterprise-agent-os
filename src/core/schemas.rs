//! Strongly typed domain models shared by every layer.
//!
//! Nothing in this module knows about LINE, SQLite, or any LLM vendor: these are the
//! channel-agnostic, storage-agnostic contracts the agents and the workflow engine speak.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

// ---------------------------------------------------------------------------
// Identity
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EmployeeRole {
    Executive,
    Manager,
    Staff,
}

impl EmployeeRole {
    /// Only executives and managers may delegate work through the Supervisor Agent.
    pub fn can_delegate(self) -> bool {
        matches!(self, EmployeeRole::Executive | EmployeeRole::Manager)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            EmployeeRole::Executive => "Executive",
            EmployeeRole::Manager => "Manager",
            EmployeeRole::Staff => "Staff",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmployeeProfile {
    pub employee_id: String,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub role: EmployeeRole,
    pub department: String,
    #[serde(default)]
    pub manager_id: Option<String>,
    /// Channel-level identity (LINE `userId`, or a `sim_*` id in Simulator Mode).
    pub line_user_id: String,
    /// Tool allow-list. The Personal Agent acting for this employee can never exceed it.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
}

// ---------------------------------------------------------------------------
// Task lifecycle
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TaskStatus {
    Dispatched,
    PrepRunning,
    AwaitingApproval,
    Approved,
    Rejected,
    Completed,
    Failed,
}

impl TaskStatus {
    pub const ALL: [TaskStatus; 7] = [
        TaskStatus::Dispatched,
        TaskStatus::PrepRunning,
        TaskStatus::AwaitingApproval,
        TaskStatus::Approved,
        TaskStatus::Rejected,
        TaskStatus::Completed,
        TaskStatus::Failed,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TaskStatus::Dispatched => "Dispatched",
            TaskStatus::PrepRunning => "PrepRunning",
            TaskStatus::AwaitingApproval => "AwaitingApproval",
            TaskStatus::Approved => "Approved",
            TaskStatus::Rejected => "Rejected",
            TaskStatus::Completed => "Completed",
            TaskStatus::Failed => "Failed",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskStatus::Rejected | TaskStatus::Completed | TaskStatus::Failed
        )
    }

    /// The legal edges of the task state machine. Everything else is rejected before it
    /// reaches the database.
    ///
    /// ```text
    /// Dispatched ─► PrepRunning ─► AwaitingApproval ─► Approved ─► Completed
    ///      │             │                │               │
    ///      └─────────────┴──► Failed ◄────┘ (Rejected) ◄──┘ (Failed)
    /// ```
    pub fn can_transition_to(self, next: TaskStatus) -> bool {
        use TaskStatus::*;
        matches!(
            (self, next),
            (Dispatched, PrepRunning)
                | (Dispatched, Failed)
                | (PrepRunning, AwaitingApproval)
                | (PrepRunning, Failed)
                | (AwaitingApproval, Approved)
                | (AwaitingApproval, Rejected)
                | (Approved, Completed)
                | (Approved, Failed)
        )
    }

    /// Traditional Chinese label used in user-facing messages.
    pub fn label_zh(self) -> &'static str {
        match self {
            TaskStatus::Dispatched => "已派發",
            TaskStatus::PrepRunning => "準備中",
            TaskStatus::AwaitingApproval => "待核准",
            TaskStatus::Approved => "已核准",
            TaskStatus::Rejected => "已退回",
            TaskStatus::Completed => "已完成",
            TaskStatus::Failed => "執行失敗",
        }
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("unknown task status `{0}`")]
pub struct UnknownTaskStatus(pub String);

impl FromStr for TaskStatus {
    type Err = UnknownTaskStatus;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        TaskStatus::ALL
            .into_iter()
            .find(|status| status.as_str() == s)
            .ok_or_else(|| UnknownTaskStatus(s.to_string()))
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("illegal task transition {from} -> {to}")]
pub struct InvalidTransition {
    pub from: TaskStatus,
    pub to: TaskStatus,
}

/// A write action drafted by the Personal Agent. It is only ever executed after the
/// assignee approves it, and only through the `ToolRegistry`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProposedAction {
    pub action_id: String,
    pub tool_name: String,
    pub arguments: serde_json::Value,
    pub human_summary: String,
}

/// The unit of delegated work handed from the Supervisor Agent to a Personal Agent.
/// Shaped so it can be serialized onto an A2A wire protocol unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskContract {
    pub task_id: String,
    pub requester_id: String,
    pub assignee_id: String,
    pub objective: String,
    pub status: TaskStatus,
    pub prep_findings: Option<String>,
    pub proposed_actions: Vec<ProposedAction>,
    pub execution_results: Vec<serde_json::Value>,
    pub final_report: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl TaskContract {
    pub fn new_dispatched(
        task_id: impl Into<String>,
        requester_id: impl Into<String>,
        assignee_id: impl Into<String>,
        objective: impl Into<String>,
    ) -> Self {
        let now = Utc::now();
        Self {
            task_id: task_id.into(),
            requester_id: requester_id.into(),
            assignee_id: assignee_id.into(),
            objective: objective.into(),
            status: TaskStatus::Dispatched,
            prep_findings: None,
            proposed_actions: Vec::new(),
            execution_results: Vec::new(),
            final_report: None,
            created_at: now,
            updated_at: now,
        }
    }

    /// Move to `next` if the state machine allows it. Returns the previous status so the
    /// caller can persist the change with a compare-and-swap on that value.
    pub fn transition(&mut self, next: TaskStatus) -> Result<TaskStatus, InvalidTransition> {
        let previous = self.status;
        if !previous.can_transition_to(next) {
            return Err(InvalidTransition {
                from: previous,
                to: next,
            });
        }
        self.status = next;
        self.updated_at = Utc::now();
        Ok(previous)
    }
}

// ---------------------------------------------------------------------------
// Channel-agnostic inbound events
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PostbackAction {
    Approve,
    Reject,
}

impl PostbackAction {
    pub fn as_str(self) -> &'static str {
        match self {
            PostbackAction::Approve => "approve",
            PostbackAction::Reject => "reject",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventPayload {
    Text {
        text: String,
    },
    Audio {
        message_id: String,
    },
    Postback {
        action: PostbackAction,
        task_id: String,
        comment: Option<String>,
    },
}

/// What every channel adapter (LINE, the web simulator, later Slack/Teams) reduces an
/// inbound webhook to before the workflow engine sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedEvent {
    /// Channel-level sender identity (e.g. LINE `userId`). Resolved to an employee by
    /// the `OrgDirectory`; never trusted as an employee id by itself.
    pub sender_channel_id: String,
    pub payload: EventPayload,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PostbackParseError {
    #[error("malformed postback data: {0}")]
    Malformed(String),
    #[error("unsupported postback action `{0}`")]
    UnsupportedAction(String),
    #[error("postback data is missing task_id")]
    MissingTaskId,
}

#[derive(Debug, Deserialize)]
struct RawPostback {
    action: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    comment: Option<String>,
}

impl NormalizedEvent {
    pub fn text(sender_channel_id: impl Into<String>, text: impl Into<String>) -> Self {
        Self {
            sender_channel_id: sender_channel_id.into(),
            payload: EventPayload::Text { text: text.into() },
        }
    }

    pub fn audio(sender_channel_id: impl Into<String>, message_id: impl Into<String>) -> Self {
        Self {
            sender_channel_id: sender_channel_id.into(),
            payload: EventPayload::Audio {
                message_id: message_id.into(),
            },
        }
    }

    pub fn postback(
        sender_channel_id: impl Into<String>,
        action: PostbackAction,
        task_id: impl Into<String>,
        comment: Option<String>,
    ) -> Self {
        Self {
            sender_channel_id: sender_channel_id.into(),
            payload: EventPayload::Postback {
                action,
                task_id: task_id.into(),
                comment,
            },
        }
    }

    /// Parse the url-encoded payload carried by approval buttons, e.g.
    /// `action=approve&task_id=<uuid>` (optionally `&comment=...`).
    pub fn from_postback_data(
        sender_channel_id: impl Into<String>,
        data: &str,
    ) -> Result<Self, PostbackParseError> {
        let raw: RawPostback = serde_urlencoded::from_str(data)
            .map_err(|e| PostbackParseError::Malformed(e.to_string()))?;
        let action = match raw.action.as_str() {
            "approve" => PostbackAction::Approve,
            "reject" => PostbackAction::Reject,
            other => return Err(PostbackParseError::UnsupportedAction(other.to_string())),
        };
        let task_id = raw.task_id.trim();
        if task_id.is_empty() {
            return Err(PostbackParseError::MissingTaskId);
        }
        let comment = raw
            .comment
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty());
        Ok(Self::postback(sender_channel_id, action, task_id, comment))
    }
}

/// Build the url-encoded postback payload for an approval button.
pub fn postback_data(action: PostbackAction, task_id: &str) -> String {
    serde_urlencoded::to_string([("action", action.as_str()), ("task_id", task_id)])
        .unwrap_or_else(|_| format!("action={}&task_id={}", action.as_str(), task_id))
}

// ---------------------------------------------------------------------------
// Audit
// ---------------------------------------------------------------------------

/// One immutable row of the audit trail. `actor_id` is who performed the action,
/// `on_behalf_of_id` is whose authority it was performed under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRecord {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub task_id: String,
    pub actor_id: String,
    pub on_behalf_of_id: String,
    pub agent_name: String,
    pub action_type: String,
    pub tool_name: Option<String>,
    pub detail_json: String,
    pub status: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips_through_strings() {
        for status in TaskStatus::ALL {
            assert_eq!(status.as_str().parse::<TaskStatus>(), Ok(status));
        }
        assert!("Bogus".parse::<TaskStatus>().is_err());
    }

    #[test]
    fn state_machine_rejects_illegal_edges() {
        use TaskStatus::*;
        assert!(Dispatched.can_transition_to(PrepRunning));
        assert!(AwaitingApproval.can_transition_to(Approved));
        assert!(AwaitingApproval.can_transition_to(Rejected));
        // A write can never be reached without passing through approval.
        assert!(!PrepRunning.can_transition_to(Approved));
        assert!(!PrepRunning.can_transition_to(Completed));
        assert!(!AwaitingApproval.can_transition_to(Completed));
        for terminal in [Rejected, Completed, Failed] {
            assert!(terminal.is_terminal());
            for next in TaskStatus::ALL {
                assert!(!terminal.can_transition_to(next));
            }
        }
    }

    #[test]
    fn transition_reports_previous_status() {
        let mut task = TaskContract::new_dispatched("t1", "emp_boss", "emp_ming", "obj");
        assert_eq!(
            task.transition(TaskStatus::PrepRunning),
            Ok(TaskStatus::Dispatched)
        );
        assert_eq!(
            task.transition(TaskStatus::Completed),
            Err(InvalidTransition {
                from: TaskStatus::PrepRunning,
                to: TaskStatus::Completed
            })
        );
        assert_eq!(task.status, TaskStatus::PrepRunning);
    }

    #[test]
    fn postback_data_round_trips() {
        let data = postback_data(PostbackAction::Approve, "abc-123");
        assert_eq!(data, "action=approve&task_id=abc-123");
        let event = NormalizedEvent::from_postback_data("U1", &data).expect("parses");
        assert_eq!(
            event.payload,
            EventPayload::Postback {
                action: PostbackAction::Approve,
                task_id: "abc-123".into(),
                comment: None
            }
        );
    }

    #[test]
    fn postback_parsing_handles_comment_and_bad_input() {
        let event = NormalizedEvent::from_postback_data(
            "U1",
            "action=reject&task_id=t1&comment=%E6%99%82%E9%96%93%E4%B8%8D%E5%90%88",
        )
        .expect("parses");
        assert_eq!(
            event.payload,
            EventPayload::Postback {
                action: PostbackAction::Reject,
                task_id: "t1".into(),
                comment: Some("時間不合".into())
            }
        );
        assert_eq!(
            NormalizedEvent::from_postback_data("U1", "action=delete&task_id=t1"),
            Err(PostbackParseError::UnsupportedAction("delete".into()))
        );
        assert_eq!(
            NormalizedEvent::from_postback_data("U1", "action=approve"),
            Err(PostbackParseError::MissingTaskId)
        );
        assert!(matches!(
            NormalizedEvent::from_postback_data("U1", "task_id=t1"),
            Err(PostbackParseError::Malformed(_))
        ));
    }
}
