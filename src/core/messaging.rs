//! The messaging port: the *only* way the agents and the workflow engine talk to people.
//!
//! ```text
//!   agents / workflow engine                         channel layer (adapters)
//!   ────────────────────────                         ────────────────────────
//!   NormalizedEvent  ◄──────────── inbound ───────── one adapter per platform
//!   MessageGateway   ───────────── outbound ───────► routed by `ChannelAddress`
//!   OutboundCard (what to say)                       rendering (how it looks)
//! ```
//!
//! Three rules keep the two sides apart:
//!
//! 1. **Addresses are opaque.** The core holds a [`ChannelAddress`] (channel id + that
//!    channel's user id) and never looks inside it. It learns addresses from inbound
//!    events and from the org directory, and hands them back unchanged.
//! 2. **Content is semantic.** The core says *what* an approval request or a closing
//!    report contains ([`OutboundCard`]); each adapter decides how that looks on its
//!    platform and how its buttons call back.
//! 3. **Platform mechanics never cross.** Signatures, tokens, delivery APIs, retry and
//!    rate-limit handling, message size limits: all of it lives behind this trait.
//!
//! Supporting another messaging platform therefore means writing an adapter in the
//! channel layer and registering it at startup. Nothing in `core` or `agents` changes.

use async_trait::async_trait;
use thiserror::Error;

use super::schemas::{EmployeeProfile, TaskStatus};

pub use super::schemas::{ChannelAddress, ChannelId};

#[derive(Debug, Error)]
pub enum ChannelError {
    #[error("channel request failed: {0}")]
    Transport(String),
    #[error("channel API returned HTTP {status}: {body}")]
    Api { status: u16, body: String },
    #[error("invalid inbound payload: {0}")]
    InvalidPayload(String),
    #[error("inbound request was not authenticated: {0}")]
    Unauthorized(String),
    #[error("audio content `{0}` was not found")]
    AudioNotFound(String),
    #[error("not supported by this channel: {0}")]
    Unsupported(String),
    #[error("no channel named `{0}` is connected")]
    UnknownChannel(ChannelId),
    #[error("invalid channel setup: {0}")]
    Setup(String),
}

// ---------------------------------------------------------------------------
// Semantic content
// ---------------------------------------------------------------------------

/// One drafted write action as shown to the approver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionPreview {
    pub tool_name: String,
    pub summary: String,
}

/// "Your manager assigned this; here is what I found and what I want to do. Approve?"
///
/// Every adapter must give the recipient a way to answer with an
/// [`ApprovalDecision`](super::schemas::ApprovalDecision) for `task_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalCard {
    pub task_id: String,
    pub requester_name: String,
    pub objective: String,
    pub prep_findings: Vec<String>,
    pub proposed_actions: Vec<ActionPreview>,
}

/// The closing report pushed back to the requester. Informational: no buttons.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionReportCard {
    pub task_id: String,
    pub assignee_name: String,
    pub status: TaskStatus,
    pub objective: String,
    pub summary: String,
    pub findings: Vec<String>,
    pub executed_actions: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundCard {
    Approval(ApprovalCard),
    CompletionReport(CompletionReportCard),
}

impl OutboundCard {
    pub fn task_id(&self) -> &str {
        match self {
            OutboundCard::Approval(card) => &card.task_id,
            OutboundCard::CompletionReport(card) => &card.task_id,
        }
    }

    /// Plain-text fallback (notification preview, clients that cannot render cards).
    pub fn alt_text(&self) -> String {
        match self {
            OutboundCard::Approval(card) => {
                format!(
                    "【待核准】{}交辦任務：{}",
                    card.requester_name, card.objective
                )
            }
            OutboundCard::CompletionReport(card) => format!(
                "【任務結案回報】{}｜{}：{}",
                card.assignee_name,
                card.status.label_zh(),
                card.objective
            ),
        }
    }
}

// ---------------------------------------------------------------------------
// The port
// ---------------------------------------------------------------------------

/// Outbound messaging as the core sees it: "say this to that address".
///
/// The implementation routes each call to whichever connected channel owns the
/// address. The core does not know how many channels there are or which one it is
/// talking through.
#[async_trait]
pub trait MessageGateway: Send + Sync {
    /// Pick an address to reach `employee` at: on `preferred` when they are bound
    /// there and that channel is connected, otherwise on any connected channel they
    /// are bound on. `None` means there is currently no way to reach them.
    fn resolve_address(
        &self,
        employee: &EmployeeProfile,
        preferred: Option<&ChannelId>,
    ) -> Option<ChannelAddress>;

    /// Whether a message to `address` could be handed to a connected channel. An
    /// address stored earlier can stop being deliverable (channel removed).
    fn can_deliver(&self, address: &ChannelAddress) -> bool;

    async fn send_text(&self, to: &ChannelAddress, text: &str) -> Result<(), ChannelError>;

    /// Deliver a rich, possibly interactive card, rendered natively by the channel.
    async fn send_card(&self, to: &ChannelAddress, card: &OutboundCard)
        -> Result<(), ChannelError>;

    /// Fetch the bytes of a voice message that arrived on `channel`.
    async fn download_audio(
        &self,
        channel: &ChannelId,
        message_id: &str,
    ) -> Result<Vec<u8>, ChannelError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alt_text_summarises_each_card() {
        let approval = OutboundCard::Approval(ApprovalCard {
            task_id: "t1".into(),
            requester_name: "陳總經理".into(),
            objective: "確認報價".into(),
            prep_findings: vec![],
            proposed_actions: vec![],
        });
        assert_eq!(approval.task_id(), "t1");
        assert_eq!(approval.alt_text(), "【待核准】陳總經理交辦任務：確認報價");

        let report = OutboundCard::CompletionReport(CompletionReportCard {
            task_id: "t2".into(),
            assignee_name: "王小明".into(),
            status: TaskStatus::Completed,
            objective: "確認報價".into(),
            summary: "完成".into(),
            findings: vec![],
            executed_actions: vec![],
        });
        assert_eq!(report.task_id(), "t2");
        assert_eq!(
            report.alt_text(),
            "【任務結案回報】王小明｜已完成：確認報價"
        );
    }
}
