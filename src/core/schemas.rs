//! Strongly typed domain models shared by every layer.
//!
//! Nothing in this module knows about a messaging platform, SQLite, or any LLM vendor:
//! these are the channel-agnostic, storage-agnostic contracts the agents and the
//! workflow engine speak.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use thiserror::Error;

// ---------------------------------------------------------------------------
// Channel-neutral addressing
// ---------------------------------------------------------------------------

/// Names one messaging channel, e.g. `line`, `slack`, `teams`, `simulator`.
///
/// The core never interprets the value: it only compares it, stores it, and hands it
/// back to the messaging gateway. Which channels exist is decided by the adapters
/// registered at startup, so adding one never touches the core.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub struct ChannelId(String);

impl ChannelId {
    /// Ids are case-insensitive and stored lower-case (`"Slack"` and `"slack"` are the
    /// same channel).
    pub fn new(id: impl AsRef<str>) -> Self {
        Self(id.as_ref().trim().to_ascii_lowercase())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<String> for ChannelId {
    fn from(id: String) -> Self {
        Self::new(id)
    }
}

impl From<&str> for ChannelId {
    fn from(id: &str) -> Self {
        Self::new(id)
    }
}

impl From<&ChannelId> for ChannelId {
    fn from(id: &ChannelId) -> Self {
        id.clone()
    }
}

impl From<ChannelId> for String {
    fn from(id: ChannelId) -> Self {
        id.0
    }
}

impl fmt::Display for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One reachable endpoint: a user on a channel.
///
/// `user_id` is whatever that channel calls its users. It is opaque here: only the
/// adapter that owns `channel` knows what it means, and the core never parses it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ChannelAddress {
    pub channel: ChannelId,
    pub user_id: String,
}

impl ChannelAddress {
    pub fn new(channel: impl Into<ChannelId>, user_id: impl Into<String>) -> Self {
        Self {
            channel: channel.into(),
            user_id: user_id.into(),
        }
    }
}

impl fmt::Display for ChannelAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.channel, self.user_id)
    }
}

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
#[serde(deny_unknown_fields)]
pub struct EmployeeProfile {
    pub employee_id: String,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub role: EmployeeRole,
    pub department: String,
    #[serde(default)]
    pub manager_id: Option<String>,
    /// How to reach this person: channel id → the id that channel knows them by.
    /// Someone can be bound on several channels, or (not onboarded yet) on none.
    #[serde(default)]
    pub channel_identities: BTreeMap<ChannelId, String>,
    /// Tool allow-list. The Personal Agent acting for this employee can never exceed it.
    #[serde(default)]
    pub allowed_tools: Vec<String>,
}

impl EmployeeProfile {
    /// This person's user id on `channel`, if they are bound there.
    pub fn identity_on(&self, channel: &ChannelId) -> Option<&str> {
        self.channel_identities.get(channel).map(String::as_str)
    }

    pub fn address_on(&self, channel: &ChannelId) -> Option<ChannelAddress> {
        self.identity_on(channel)
            .map(|user_id| ChannelAddress::new(channel, user_id))
    }

    /// True when `address` is one of this person's bound identities.
    pub fn owns_address(&self, address: &ChannelAddress) -> bool {
        self.identity_on(&address.channel) == Some(address.user_id.as_str())
    }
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
    /// Where the requester asked from, and so where the closing report goes. Stored
    /// with the task so the answer finds its way back after a restart.
    #[serde(default)]
    pub reply_to: Option<ChannelAddress>,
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
            reply_to: None,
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

/// What an approver decided about a pending task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalDecision {
    Approve,
    Reject,
}

impl ApprovalDecision {
    pub const fn as_str(self) -> &'static str {
        match self {
            ApprovalDecision::Approve => "approve",
            ApprovalDecision::Reject => "reject",
        }
    }

    /// Button caption, shared by every channel so the wording stays consistent.
    pub const fn label_zh(self) -> &'static str {
        match self {
            ApprovalDecision::Approve => "核准並回報老闆",
            ApprovalDecision::Reject => "退回 / 取消",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventPayload {
    /// A typed instruction.
    Text { text: String },
    /// A voice message. `message_id` is the handle the originating channel gave it;
    /// the bytes are fetched through the messaging gateway, from that same channel.
    Audio { message_id: String },
    /// The approver pressed a button on an approval card.
    Decision {
        decision: ApprovalDecision,
        task_id: String,
        comment: Option<String>,
    },
}

/// What every channel adapter reduces an inbound message to before the workflow engine
/// sees it. However a platform delivers messages (webhook, socket, polling) and
/// whatever it calls its buttons, this is the only shape that crosses into the core.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedEvent {
    /// Who sent it, as the channel knows them. This is an identity *claim*: the
    /// `OrgDirectory` decides which employee (if any) it belongs to.
    pub sender: ChannelAddress,
    pub payload: EventPayload,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DecisionParseError {
    #[error("malformed decision data: {0}")]
    Malformed(String),
    #[error("unsupported decision `{0}`")]
    UnsupportedAction(String),
    #[error("decision data is missing task_id")]
    MissingTaskId,
}

#[derive(Debug, Deserialize)]
struct RawDecision {
    action: String,
    #[serde(default)]
    task_id: String,
    #[serde(default)]
    comment: Option<String>,
}

impl NormalizedEvent {
    pub fn text(sender: ChannelAddress, text: impl Into<String>) -> Self {
        Self {
            sender,
            payload: EventPayload::Text { text: text.into() },
        }
    }

    pub fn audio(sender: ChannelAddress, message_id: impl Into<String>) -> Self {
        Self {
            sender,
            payload: EventPayload::Audio {
                message_id: message_id.into(),
            },
        }
    }

    pub fn decision(
        sender: ChannelAddress,
        decision: ApprovalDecision,
        task_id: impl Into<String>,
        comment: Option<String>,
    ) -> Self {
        Self {
            sender,
            payload: EventPayload::Decision {
                decision,
                task_id: task_id.into(),
                comment,
            },
        }
    }

    /// Parse the compact form produced by [`decision_data`], e.g.
    /// `action=approve&task_id=<uuid>` (optionally `&comment=...`).
    pub fn from_decision_data(
        sender: ChannelAddress,
        data: &str,
    ) -> Result<Self, DecisionParseError> {
        let raw: RawDecision = serde_urlencoded::from_str(data)
            .map_err(|e| DecisionParseError::Malformed(e.to_string()))?;
        let decision = match raw.action.as_str() {
            "approve" => ApprovalDecision::Approve,
            "reject" => ApprovalDecision::Reject,
            other => return Err(DecisionParseError::UnsupportedAction(other.to_string())),
        };
        let task_id = raw.task_id.trim();
        if task_id.is_empty() {
            return Err(DecisionParseError::MissingTaskId);
        }
        let comment = raw
            .comment
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty());
        Ok(Self::decision(sender, decision, task_id, comment))
    }
}

/// Encode a decision as one short url-encoded string. Adapters put it in whatever
/// their platform offers for a button's callback value and feed it back through
/// [`NormalizedEvent::from_decision_data`]; adapters whose platform carries structured
/// callback values can build a [`NormalizedEvent::decision`] directly instead.
pub fn decision_data(decision: ApprovalDecision, task_id: &str) -> String {
    serde_urlencoded::to_string([("action", decision.as_str()), ("task_id", task_id)])
        .unwrap_or_else(|_| format!("action={}&task_id={}", decision.as_str(), task_id))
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

    fn sender() -> ChannelAddress {
        ChannelAddress::new("chat", "U1")
    }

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
    fn decision_data_round_trips() {
        let data = decision_data(ApprovalDecision::Approve, "abc-123");
        assert_eq!(data, "action=approve&task_id=abc-123");
        let event = NormalizedEvent::from_decision_data(sender(), &data).expect("parses");
        assert_eq!(
            event.payload,
            EventPayload::Decision {
                decision: ApprovalDecision::Approve,
                task_id: "abc-123".into(),
                comment: None
            }
        );
    }

    #[test]
    fn decision_parsing_handles_comment_and_bad_input() {
        let event = NormalizedEvent::from_decision_data(
            sender(),
            "action=reject&task_id=t1&comment=%E6%99%82%E9%96%93%E4%B8%8D%E5%90%88",
        )
        .expect("parses");
        assert_eq!(
            event.payload,
            EventPayload::Decision {
                decision: ApprovalDecision::Reject,
                task_id: "t1".into(),
                comment: Some("時間不合".into())
            }
        );
        assert_eq!(
            NormalizedEvent::from_decision_data(sender(), "action=delete&task_id=t1"),
            Err(DecisionParseError::UnsupportedAction("delete".into()))
        );
        assert_eq!(
            NormalizedEvent::from_decision_data(sender(), "action=approve"),
            Err(DecisionParseError::MissingTaskId)
        );
        assert!(matches!(
            NormalizedEvent::from_decision_data(sender(), "task_id=t1"),
            Err(DecisionParseError::Malformed(_))
        ));
    }

    #[test]
    fn channel_ids_are_normalised_and_work_as_map_keys() {
        assert_eq!(ChannelId::new(" Slack "), ChannelId::new("slack"));
        assert_eq!(
            ChannelAddress::new("Chat", "U1").to_string(),
            "chat:U1",
            "user ids are opaque and keep their case"
        );

        let profile: EmployeeProfile = serde_json::from_value(serde_json::json!({
            "employee_id": "emp_a",
            "name": "A",
            "role": "Staff",
            "department": "d",
            "channel_identities": { "Chat": "U1", "pager": "42" }
        }))
        .expect("deserializes");
        assert_eq!(profile.identity_on(&ChannelId::new("chat")), Some("U1"));
        assert_eq!(profile.identity_on(&ChannelId::new("mail")), None);
        assert!(profile.owns_address(&ChannelAddress::new("pager", "42")));
        assert!(!profile.owns_address(&ChannelAddress::new("pager", "43")));
        assert!(!profile.owns_address(&ChannelAddress::new("chat", "42")));

        let json = serde_json::to_value(&profile).expect("serializes");
        assert_eq!(json["channel_identities"]["chat"], "U1");
    }

    #[test]
    fn unknown_profile_fields_are_rejected_instead_of_silently_ignored() {
        // A directory entry written for an older schema must fail loudly, not load as
        // an employee nobody can reach.
        let result = serde_json::from_value::<EmployeeProfile>(serde_json::json!({
            "employee_id": "emp_a",
            "name": "A",
            "role": "Staff",
            "department": "d",
            "some_legacy_user_id": "U1"
        }));
        assert!(result.is_err());
    }
}
