//! Messaging port (`MessagingChannel`) plus the in-memory simulator channel.
//!
//! The workflow engine hands the channel *semantic* cards ([`OutboundCard`]): what the
//! approval request or the completion report says, not how it looks. Each adapter owns
//! the rendering (LINE Flex here; Slack Block Kit or Teams Adaptive Cards later), which
//! is what lets LINE be swapped without touching orchestration code.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::RwLock;

use super::flex_templates;
use crate::core::schemas::{EventPayload, NormalizedEvent, PostbackAction, TaskStatus};

#[derive(Debug, Error)]
pub enum ChannelError {
    #[error("channel request failed: {0}")]
    Transport(String),
    #[error("channel API returned HTTP {status}: {body}")]
    Api { status: u16, body: String },
    #[error("invalid webhook payload: {0}")]
    InvalidPayload(String),
    #[error("audio content `{0}` was not found")]
    AudioNotFound(String),
    #[error("not supported by this channel: {0}")]
    Unsupported(String),
}

/// One drafted write action as shown to the approver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionPreview {
    pub tool_name: String,
    pub summary: String,
}

/// "Your manager assigned this; here is what I found and what I want to do. Approve?"
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovalCard {
    pub task_id: String,
    pub requester_name: String,
    pub objective: String,
    pub prep_findings: Vec<String>,
    pub proposed_actions: Vec<ActionPreview>,
}

/// The closing report pushed back to the requester.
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

#[async_trait]
pub trait MessagingChannel: Send + Sync {
    fn name(&self) -> &str;

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError>;

    /// Deliver a rich interactive card (rendered as a LINE Flex Message by the LINE
    /// adapter and by the simulator).
    async fn send_flex_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError>;

    /// Fetch the binary content of a voice message.
    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError>;
}

// ---------------------------------------------------------------------------
// Simulator
// ---------------------------------------------------------------------------

/// Channel ids with this prefix are simulator personas, never real LINE users.
pub const SIMULATOR_USER_PREFIX: &str = "sim_";

pub fn is_simulator_user(user_id: &str) -> bool {
    user_id.starts_with(SIMULATOR_USER_PREFIX)
}

const MAX_FEED_MESSAGES: usize = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageDirection {
    /// A human said it to the bot.
    Inbound,
    /// The bot said it to a human.
    Outbound,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SimulatorMessageKind {
    Text,
    Flex,
    Postback,
    Audio,
}

/// One entry of the conversation feed the dashboard renders.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SimulatorMessage {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub direction: MessageDirection,
    pub user_id: String,
    pub kind: SimulatorMessageKind,
    pub text: Option<String>,
    pub alt_text: Option<String>,
    pub flex: Option<Value>,
}

#[derive(Default)]
struct SimulatorState {
    next_seq: u64,
    messages: VecDeque<SimulatorMessage>,
    audio: HashMap<String, Vec<u8>>,
}

impl SimulatorState {
    fn push(
        &mut self,
        direction: MessageDirection,
        user_id: &str,
        kind: SimulatorMessageKind,
        text: Option<String>,
        alt_text: Option<String>,
        flex: Option<Value>,
    ) {
        self.next_seq += 1;
        self.messages.push_back(SimulatorMessage {
            seq: self.next_seq,
            timestamp: Utc::now(),
            direction,
            user_id: user_id.to_string(),
            kind,
            text,
            alt_text,
            flex,
        });
        while self.messages.len() > MAX_FEED_MESSAGES {
            self.messages.pop_front();
        }
    }
}

/// A fully functional channel that keeps the conversation in memory. It backs the web
/// simulator and the integration tests, and mirrors live LINE traffic for the dashboard.
#[derive(Default)]
pub struct InMemorySimulatorChannel {
    state: RwLock<SimulatorState>,
}

impl InMemorySimulatorChannel {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record what a human sent, so both sides of the chat show up in the feed.
    pub async fn record_inbound(&self, event: &NormalizedEvent) {
        let (kind, text) = match &event.payload {
            EventPayload::Text { text } => (SimulatorMessageKind::Text, text.clone()),
            EventPayload::Audio { .. } => (SimulatorMessageKind::Audio, "🎤 語音訊息".to_string()),
            EventPayload::Postback {
                action, comment, ..
            } => {
                let label = match action {
                    PostbackAction::Approve => flex_templates::APPROVE_LABEL,
                    PostbackAction::Reject => flex_templates::REJECT_LABEL,
                };
                let text = match comment {
                    Some(comment) => format!("{label}（{comment}）"),
                    None => label.to_string(),
                };
                (SimulatorMessageKind::Postback, text)
            }
        };
        self.state.write().await.push(
            MessageDirection::Inbound,
            &event.sender_channel_id,
            kind,
            Some(text),
            None,
            None,
        );
    }

    /// Make a voice message available to `download_audio` (simulator and tests).
    pub async fn seed_audio(&self, message_id: impl Into<String>, bytes: Vec<u8>) {
        self.state
            .write()
            .await
            .audio
            .insert(message_id.into(), bytes);
    }

    /// The whole feed, oldest first.
    pub async fn messages(&self) -> Vec<SimulatorMessage> {
        self.state.read().await.messages.iter().cloned().collect()
    }

    /// Messages the bot sent to one user, oldest first.
    pub async fn outbound_for(&self, user_id: &str) -> Vec<SimulatorMessage> {
        self.state
            .read()
            .await
            .messages
            .iter()
            .filter(|m| m.direction == MessageDirection::Outbound && m.user_id == user_id)
            .cloned()
            .collect()
    }

    async fn mirror_text(&self, user_id: &str, text: &str) {
        self.state.write().await.push(
            MessageDirection::Outbound,
            user_id,
            SimulatorMessageKind::Text,
            Some(text.to_string()),
            None,
            None,
        );
    }

    async fn mirror_card(&self, user_id: &str, card: &OutboundCard) {
        self.state.write().await.push(
            MessageDirection::Outbound,
            user_id,
            SimulatorMessageKind::Flex,
            None,
            Some(card.alt_text()),
            Some(flex_templates::render(card)),
        );
    }
}

#[async_trait]
impl MessagingChannel for InMemorySimulatorChannel {
    fn name(&self) -> &str {
        "simulator"
    }

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError> {
        self.mirror_text(user_id, text).await;
        Ok(())
    }

    async fn send_flex_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError> {
        self.mirror_card(user_id, card).await;
        Ok(())
    }

    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError> {
        self.state
            .read()
            .await
            .audio
            .get(message_id)
            .cloned()
            .ok_or_else(|| ChannelError::AudioNotFound(message_id.to_string()))
    }
}

/// Dual-channel delivery: everything goes to the primary channel (LINE) *and* is
/// mirrored into the simulator feed so the dashboard shows the live conversation.
/// Simulator personas (`sim_*`) only exist in the feed and are never pushed to LINE.
pub struct MirroredChannel {
    primary: Arc<dyn MessagingChannel>,
    mirror: Arc<InMemorySimulatorChannel>,
}

impl MirroredChannel {
    pub fn new(primary: Arc<dyn MessagingChannel>, mirror: Arc<InMemorySimulatorChannel>) -> Self {
        Self { primary, mirror }
    }
}

#[async_trait]
impl MessagingChannel for MirroredChannel {
    fn name(&self) -> &str {
        self.primary.name()
    }

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError> {
        self.mirror.mirror_text(user_id, text).await;
        if is_simulator_user(user_id) {
            return Ok(());
        }
        self.primary.send_text(user_id, text).await
    }

    async fn send_flex_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError> {
        self.mirror.mirror_card(user_id, card).await;
        if is_simulator_user(user_id) {
            return Ok(());
        }
        self.primary.send_flex_card(user_id, card).await
    }

    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError> {
        match self.mirror.download_audio(message_id).await {
            Ok(bytes) => Ok(bytes),
            Err(_) => self.primary.download_audio(message_id).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn approval_card() -> OutboundCard {
        OutboundCard::Approval(ApprovalCard {
            task_id: "task-1".into(),
            requester_name: "陳總經理".into(),
            objective: "確認報價".into(),
            prep_findings: vec!["重點".into()],
            proposed_actions: vec![],
        })
    }

    #[tokio::test]
    async fn simulator_keeps_an_ordered_feed_of_both_directions() {
        let channel = InMemorySimulatorChannel::new();
        channel
            .record_inbound(&NormalizedEvent::text("sim_boss", "請小明處理"))
            .await;
        channel.send_text("sim_boss", "已派發").await.expect("ok");
        channel
            .send_flex_card("sim_ming", &approval_card())
            .await
            .expect("ok");
        channel
            .record_inbound(&NormalizedEvent::postback(
                "sim_ming",
                PostbackAction::Reject,
                "task-1",
                Some("時間不合".into()),
            ))
            .await;

        let feed = channel.messages().await;
        assert_eq!(
            feed.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(feed[0].direction, MessageDirection::Inbound);
        assert_eq!(feed[2].kind, SimulatorMessageKind::Flex);
        assert_eq!(
            feed[2].flex.as_ref().map(|f| f["type"].clone()),
            Some("bubble".into())
        );
        assert_eq!(feed[3].text.as_deref(), Some("退回 / 取消（時間不合）"));
        assert_eq!(channel.outbound_for("sim_ming").await.len(), 1);

        let serialized = serde_json::to_value(&feed[2]).expect("serializes");
        assert_eq!(serialized["direction"], "outbound");
        assert_eq!(serialized["kind"], "flex");
    }

    #[tokio::test]
    async fn feed_is_bounded() {
        let channel = InMemorySimulatorChannel::new();
        for i in 0..(MAX_FEED_MESSAGES + 25) {
            channel
                .send_text("sim_boss", &format!("m{i}"))
                .await
                .expect("ok");
        }
        let feed = channel.messages().await;
        assert_eq!(feed.len(), MAX_FEED_MESSAGES);
        assert_eq!(
            feed[0].seq, 26,
            "oldest entries are evicted, seq keeps increasing"
        );
    }

    struct FailingPrimary;

    #[async_trait]
    impl MessagingChannel for FailingPrimary {
        fn name(&self) -> &str {
            "line"
        }
        async fn send_text(&self, _: &str, _: &str) -> Result<(), ChannelError> {
            Err(ChannelError::Transport("primary must not be called".into()))
        }
        async fn send_flex_card(&self, _: &str, _: &OutboundCard) -> Result<(), ChannelError> {
            Err(ChannelError::Transport("primary must not be called".into()))
        }
        async fn download_audio(&self, id: &str) -> Result<Vec<u8>, ChannelError> {
            Err(ChannelError::AudioNotFound(id.to_string()))
        }
    }

    #[tokio::test]
    async fn mirrored_channel_never_pushes_simulator_personas_to_the_primary() {
        let mirror = Arc::new(InMemorySimulatorChannel::new());
        let channel = MirroredChannel::new(Arc::new(FailingPrimary), Arc::clone(&mirror));

        channel
            .send_text("sim_boss", "hi")
            .await
            .expect("sim users skip the primary");
        channel
            .send_flex_card("sim_ming", &approval_card())
            .await
            .expect("ok");
        // A real user id reaches the primary (which fails here) but is still mirrored.
        assert!(channel.send_text("Uabc123", "hi").await.is_err());
        assert_eq!(mirror.messages().await.len(), 3);

        mirror.seed_audio("m1", vec![1, 2, 3]).await;
        assert_eq!(
            channel.download_audio("m1").await.expect("seeded"),
            vec![1, 2, 3]
        );
        assert!(channel.download_audio("missing").await.is_err());
    }
}
