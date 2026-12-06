//! The adapter SPI: what one messaging platform integration implements.
//!
//! ```text
//!                    ┌──────────────────────────── channel layer ───────────────────────────┐
//!   core / agents    │                                                                      │
//!   MessageGateway ──┼─► ChannelHub ──┬─► MessagingChannel  "line"   (LineChannelAdapter)   │
//!   NormalizedEvent ◄┼── (routing)    ├─► MessagingChannel  "slack"  (your adapter)         │
//!                    │                └─► MessagingChannel  "simulator"                     │
//!                    │   POST /webhook/{channel} ──► WebhookReceiver of that channel        │
//!                    └──────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! An adapter is two small traits:
//!
//! * [`MessagingChannel`] — outbound. Send text, render and send a semantic
//!   [`OutboundCard`] in the platform's native format, fetch voice message bytes.
//! * [`WebhookReceiver`] — inbound (optional). Authenticate one HTTP request from the
//!   platform and reduce it to [`NormalizedEvent`]s.
//!
//! Everything platform-specific stays inside the adapter: credentials, signature
//! schemes, delivery APIs and their tokens, size limits, card markup, button callback
//! formats. The agents never see any of it; they see addresses and semantic content.

use std::sync::Arc;

use async_trait::async_trait;
use axum::http::HeaderMap;

use crate::core::schemas::{ChannelAddress, ChannelId, NormalizedEvent};

pub use crate::core::messaging::{
    ActionPreview, ApprovalCard, ChannelError, CompletionReportCard, OutboundCard,
};

/// Outbound half of an adapter. `user_id` is always this channel's own id for the
/// recipient, exactly as the adapter reported it in an inbound event or as it is
/// written under this channel's name in the org directory.
#[async_trait]
pub trait MessagingChannel: Send + Sync {
    /// Stable name of this channel. It is the key under `channel_identities` in the
    /// org directory, the `channel` of every [`ChannelAddress`] this adapter produces,
    /// and the last segment of its webhook URL (`/webhook/{id}`).
    fn id(&self) -> ChannelId;

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError>;

    /// Render `card` natively and deliver it. An approval card must let the recipient
    /// answer; the answer comes back as an `EventPayload::Decision` for the card's
    /// task (see `core::schemas::decision_data` for a ready-made callback encoding).
    async fn send_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError>;

    /// Fetch the bytes of a voice message this channel delivered earlier. Channels
    /// without voice messages keep the default.
    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError> {
        Err(ChannelError::Unsupported(format!(
            "channel `{}` cannot download audio `{message_id}`",
            self.id()
        )))
    }

    /// Convenience for adapters building inbound events.
    fn address(&self, user_id: &str) -> ChannelAddress {
        ChannelAddress::new(self.id(), user_id)
    }
}

/// A body to answer the platform with. Most platforms only need an empty `200`, but
/// some run a handshake over the same URL (echoing a challenge, for example).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookReply {
    pub content_type: String,
    pub body: String,
}

/// What one authenticated inbound request amounted to.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WebhookOutcome {
    /// Events for the workflow engine. Things the platform sends that the system does
    /// not act on (stickers, joins, typing indicators, ...) are simply left out.
    pub events: Vec<NormalizedEvent>,
    /// `None` answers with an empty `200 OK`.
    pub reply: Option<WebhookReply>,
}

impl WebhookOutcome {
    pub fn events(events: Vec<NormalizedEvent>) -> Self {
        Self {
            events,
            reply: None,
        }
    }
}

/// Inbound half of an adapter, for platforms that call us over HTTP.
#[async_trait]
pub trait WebhookReceiver: Send + Sync {
    /// Authenticate the request against the **raw** body, then parse it.
    ///
    /// * not authentic → [`ChannelError::Unauthorized`] (answered with `401`);
    /// * authentic but unparseable → [`ChannelError::InvalidPayload`] (`400`).
    ///
    /// Nothing reaches the workflow engine unless this returns `Ok`.
    async fn receive(
        &self,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<WebhookOutcome, ChannelError>;
}

/// One adapter as handed to the [`ChannelHub`](super::hub::ChannelHub).
#[derive(Clone)]
pub struct ChannelRegistration {
    pub channel: Arc<dyn MessagingChannel>,
    pub webhook: Option<Arc<dyn WebhookReceiver>>,
}

impl ChannelRegistration {
    /// A channel the system only sends on, or whose inbound side is not a webhook.
    pub fn outbound_only(channel: Arc<dyn MessagingChannel>) -> Self {
        Self {
            channel,
            webhook: None,
        }
    }

    /// The usual case: one adapter object implements both halves.
    pub fn with_webhook<A>(adapter: Arc<A>) -> Self
    where
        A: MessagingChannel + WebhookReceiver + 'static,
    {
        Self {
            channel: Arc::clone(&adapter) as Arc<dyn MessagingChannel>,
            webhook: Some(adapter as Arc<dyn WebhookReceiver>),
        }
    }

    pub fn id(&self) -> ChannelId {
        self.channel.id()
    }
}
