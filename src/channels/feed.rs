//! `ConversationFeed`: a bounded, in-memory transcript of everything said on every
//! connected channel, in both directions.
//!
//! It exists for the dashboard (and for tests): the Control Tower shows the live
//! conversation whichever channel carried it. It is an observer. Nothing is routed
//! through it and losing it loses no state.

use std::collections::VecDeque;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::RwLock;

use super::flex_templates;
use crate::core::messaging::OutboundCard;
use crate::core::schemas::{ChannelAddress, ChannelId, EventPayload, NormalizedEvent};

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
pub enum FeedMessageKind {
    Text,
    /// A rich card (approval request, completion report).
    Card,
    /// The human pressed a button on an approval card.
    Decision,
    Audio,
}

/// One entry of the transcript.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FeedMessage {
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub direction: MessageDirection,
    /// Which channel carried it.
    pub channel: ChannelId,
    /// That channel's id for the human on the other end.
    pub user_id: String,
    pub kind: FeedMessageKind,
    pub text: Option<String>,
    pub alt_text: Option<String>,
    /// Preview of a card for the dashboard's phone mock-up. The dashboard draws every
    /// card in one bubble format regardless of the channel that delivered it; this is
    /// *not* necessarily the markup that channel sent.
    pub flex: Option<Value>,
    /// `false` when the channel refused or failed to deliver an outbound message.
    pub delivered: bool,
}

impl FeedMessage {
    pub fn address(&self) -> ChannelAddress {
        ChannelAddress::new(&self.channel, self.user_id.clone())
    }
}

#[derive(Default)]
struct FeedState {
    next_seq: u64,
    messages: VecDeque<FeedMessage>,
}

struct Entry {
    direction: MessageDirection,
    kind: FeedMessageKind,
    text: Option<String>,
    alt_text: Option<String>,
    flex: Option<Value>,
    delivered: bool,
}

#[derive(Default)]
pub struct ConversationFeed {
    state: RwLock<FeedState>,
}

impl ConversationFeed {
    pub fn new() -> Self {
        Self::default()
    }

    async fn push(&self, address: &ChannelAddress, entry: Entry) {
        let mut state = self.state.write().await;
        state.next_seq += 1;
        let seq = state.next_seq;
        state.messages.push_back(FeedMessage {
            seq,
            timestamp: Utc::now(),
            direction: entry.direction,
            channel: address.channel.clone(),
            user_id: address.user_id.clone(),
            kind: entry.kind,
            text: entry.text,
            alt_text: entry.alt_text,
            flex: entry.flex,
            delivered: entry.delivered,
        });
        while state.messages.len() > MAX_FEED_MESSAGES {
            state.messages.pop_front();
        }
    }

    /// Record what a human sent, so both sides of the chat show up.
    pub async fn record_inbound(&self, event: &NormalizedEvent) {
        let (kind, text) = match &event.payload {
            EventPayload::Text { text } => (FeedMessageKind::Text, text.clone()),
            EventPayload::Audio { .. } => (FeedMessageKind::Audio, "🎤 語音訊息".to_string()),
            EventPayload::Decision {
                decision, comment, ..
            } => {
                let label = decision.label_zh();
                let text = match comment {
                    Some(comment) => format!("{label}（{comment}）"),
                    None => label.to_string(),
                };
                (FeedMessageKind::Decision, text)
            }
        };
        self.push(
            &event.sender,
            Entry {
                direction: MessageDirection::Inbound,
                kind,
                text: Some(text),
                alt_text: None,
                flex: None,
                delivered: true,
            },
        )
        .await;
    }

    pub async fn record_outbound_text(&self, to: &ChannelAddress, text: &str, delivered: bool) {
        self.push(
            to,
            Entry {
                direction: MessageDirection::Outbound,
                kind: FeedMessageKind::Text,
                text: Some(text.to_string()),
                alt_text: None,
                flex: None,
                delivered,
            },
        )
        .await;
    }

    pub async fn record_outbound_card(
        &self,
        to: &ChannelAddress,
        card: &OutboundCard,
        delivered: bool,
    ) {
        self.push(
            to,
            Entry {
                direction: MessageDirection::Outbound,
                kind: FeedMessageKind::Card,
                text: None,
                alt_text: Some(card.alt_text()),
                flex: Some(flex_templates::render(card)),
                delivered,
            },
        )
        .await;
    }

    /// The whole transcript, oldest first.
    pub async fn messages(&self) -> Vec<FeedMessage> {
        self.state.read().await.messages.iter().cloned().collect()
    }

    /// Messages the bot sent to one address, oldest first.
    pub async fn outbound_for(&self, address: &ChannelAddress) -> Vec<FeedMessage> {
        self.state
            .read()
            .await
            .messages
            .iter()
            .filter(|m| {
                m.direction == MessageDirection::Outbound
                    && m.channel == address.channel
                    && m.user_id == address.user_id
            })
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::messaging::ApprovalCard;
    use crate::core::schemas::ApprovalDecision;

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
    async fn keeps_an_ordered_transcript_of_both_directions_across_channels() {
        let feed = ConversationFeed::new();
        let boss = ChannelAddress::new("chat", "U-boss");
        let ming = ChannelAddress::new("pager", "42");

        feed.record_inbound(&NormalizedEvent::text(boss.clone(), "請小明處理"))
            .await;
        feed.record_outbound_text(&boss, "已派發", true).await;
        feed.record_outbound_card(&ming, &approval_card(), true)
            .await;
        feed.record_inbound(&NormalizedEvent::decision(
            ming.clone(),
            ApprovalDecision::Reject,
            "task-1",
            Some("時間不合".into()),
        ))
        .await;
        feed.record_outbound_text(&ming, "送不出去", false).await;

        let messages = feed.messages().await;
        assert_eq!(
            messages.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        assert_eq!(messages[0].direction, MessageDirection::Inbound);
        assert_eq!(messages[0].address(), boss);
        assert_eq!(messages[2].kind, FeedMessageKind::Card);
        assert_eq!(
            messages[2].flex.as_ref().map(|f| f["type"].clone()),
            Some("bubble".into())
        );
        assert_eq!(messages[3].text.as_deref(), Some("退回 / 取消（時間不合）"));
        assert!(!messages[4].delivered);

        // Same user id on another channel is somebody else's conversation.
        assert_eq!(feed.outbound_for(&ming).await.len(), 2);
        assert!(feed
            .outbound_for(&ChannelAddress::new("chat", "42"))
            .await
            .is_empty());

        let serialized = serde_json::to_value(&messages[2]).expect("serializes");
        assert_eq!(serialized["direction"], "outbound");
        assert_eq!(serialized["kind"], "card");
        assert_eq!(serialized["channel"], "pager");
        assert_eq!(serialized["user_id"], "42");
        assert_eq!(serialized["delivered"], true);
    }

    #[tokio::test]
    async fn feed_is_bounded() {
        let feed = ConversationFeed::new();
        let boss = ChannelAddress::new("chat", "U-boss");
        for i in 0..(MAX_FEED_MESSAGES + 25) {
            feed.record_outbound_text(&boss, &format!("m{i}"), true)
                .await;
        }
        let messages = feed.messages().await;
        assert_eq!(messages.len(), MAX_FEED_MESSAGES);
        assert_eq!(
            messages[0].seq, 26,
            "oldest entries are evicted, seq keeps increasing"
        );
    }
}
