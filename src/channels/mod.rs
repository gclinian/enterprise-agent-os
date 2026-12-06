//! Channel layer: the `MessagingChannel` port, the LINE adapter, the in-memory
//! simulator channel, and LINE Flex Message templates.

pub mod base;
pub mod flex_templates;
pub mod line;

pub use base::{
    ActionPreview, ApprovalCard, ChannelError, CompletionReportCard, InMemorySimulatorChannel,
    MessageDirection, MessagingChannel, MirroredChannel, OutboundCard, SimulatorMessage,
    SimulatorMessageKind,
};
pub use line::LineChannelAdapter;
