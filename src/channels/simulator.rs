//! The simulator channel: a channel with no network on the other end.
//!
//! Its "devices" are the two phone mock-ups on the dashboard (and the assertions in the
//! integration tests). They read what was said from the
//! [`ConversationFeed`](super::feed::ConversationFeed), which the
//! [`ChannelHub`](super::hub::ChannelHub) fills for every channel, so delivering a
//! message here has nothing left to do. It is an ordinary adapter in every other
//! respect: its own id, its own user ids, registered next to the real channels.

use std::collections::HashMap;

use async_trait::async_trait;
use tokio::sync::RwLock;

use super::base::{ChannelError, MessagingChannel, OutboundCard};
use crate::core::schemas::ChannelId;

/// Channel id of the simulator, as written under `channel_identities` in the org
/// directory.
pub const SIMULATOR_CHANNEL_ID: &str = "simulator";

#[derive(Default)]
pub struct SimulatorChannel {
    audio: RwLock<HashMap<String, Vec<u8>>>,
}

impl SimulatorChannel {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn channel_id() -> ChannelId {
        ChannelId::new(SIMULATOR_CHANNEL_ID)
    }

    /// Make a voice message available to `download_audio`.
    pub async fn seed_audio(&self, message_id: impl Into<String>, bytes: Vec<u8>) {
        self.audio.write().await.insert(message_id.into(), bytes);
    }
}

#[async_trait]
impl MessagingChannel for SimulatorChannel {
    fn id(&self) -> ChannelId {
        Self::channel_id()
    }

    async fn send_text(&self, _user_id: &str, _text: &str) -> Result<(), ChannelError> {
        Ok(())
    }

    async fn send_card(&self, _user_id: &str, _card: &OutboundCard) -> Result<(), ChannelError> {
        Ok(())
    }

    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError> {
        self.audio
            .read()
            .await
            .get(message_id)
            .cloned()
            .ok_or_else(|| ChannelError::AudioNotFound(message_id.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn serves_seeded_audio_and_reports_missing_content() {
        let channel = SimulatorChannel::new();
        assert_eq!(channel.id().as_str(), "simulator");
        assert_eq!(
            channel.address("sim_boss").to_string(),
            "simulator:sim_boss"
        );

        channel.seed_audio("m1", vec![1, 2, 3]).await;
        assert_eq!(
            channel.download_audio("m1").await.expect("seeded"),
            vec![1, 2, 3]
        );
        assert!(matches!(
            channel.download_audio("missing").await,
            Err(ChannelError::AudioNotFound(_))
        ));
    }
}
