//! Channel layer: everything that knows about a concrete messaging platform.
//!
//! * [`base`] — the adapter SPI (`MessagingChannel`, `WebhookReceiver`).
//! * [`hub`] — `ChannelHub`, the router that implements the core's `MessageGateway`
//!   over all registered adapters.
//! * [`feed`] — cross-channel conversation transcript for the dashboard.
//! * [`mod@line`] + [`flex_templates`] — the LINE adapter and its card markup.
//! * [`simulator`] — the network-less channel behind the dashboard's phone mock-ups.
//!
//! Adding a platform = one new module here implementing the SPI, plus one line where
//! adapters are registered (`configured_channels` in `lib.rs`).

pub mod base;
pub mod feed;
pub mod flex_templates;
pub mod hub;
pub mod line;
pub mod simulator;

pub use base::{
    ActionPreview, ApprovalCard, ChannelError, ChannelRegistration, CompletionReportCard,
    MessagingChannel, OutboundCard, WebhookOutcome, WebhookReceiver, WebhookReply,
};
pub use feed::{ConversationFeed, FeedMessage, FeedMessageKind, MessageDirection};
pub use hub::ChannelHub;
pub use line::LineChannelAdapter;
pub use simulator::{SimulatorChannel, SIMULATOR_CHANNEL_ID};
