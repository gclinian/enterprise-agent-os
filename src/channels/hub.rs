//! `ChannelHub`: the one [`MessageGateway`] the core is given.
//!
//! It owns the set of connected adapters and does the only two things that need to
//! know there is more than one of them:
//!
//! * **outbound** — route a message to the adapter named by the address's channel;
//! * **inbound** — hand a webhook request to that channel's receiver, and refuse any
//!   event in which an adapter claims to speak for a channel other than its own.
//!
//! Every message it carries is also written to the [`ConversationFeed`] so the
//! dashboard can show the conversation regardless of channel.

use std::sync::Arc;

use async_trait::async_trait;
use axum::http::HeaderMap;

use super::base::{ChannelRegistration, MessagingChannel, WebhookOutcome};
use super::feed::ConversationFeed;
use crate::core::messaging::{ChannelError, MessageGateway, OutboundCard};
use crate::core::schemas::{ChannelAddress, ChannelId, EmployeeProfile, NormalizedEvent};

pub struct ChannelHub {
    /// Registration order is the fallback order when a recipient is bound on several
    /// channels and none is preferred.
    channels: Vec<ChannelRegistration>,
    feed: Arc<ConversationFeed>,
}

impl ChannelHub {
    pub fn new(feed: Arc<ConversationFeed>) -> Self {
        Self {
            channels: Vec::new(),
            feed,
        }
    }

    /// Connect one adapter. Ids must be unique: an address has to name exactly one
    /// adapter.
    pub fn register(&mut self, registration: ChannelRegistration) -> Result<(), ChannelError> {
        let id = registration.id();
        if id.is_empty() {
            return Err(ChannelError::Setup(
                "a channel must have a non-empty id".to_string(),
            ));
        }
        if self.is_connected(&id) {
            return Err(ChannelError::Setup(format!(
                "channel `{id}` is registered twice"
            )));
        }
        self.channels.push(registration);
        Ok(())
    }

    fn registration(&self, id: &ChannelId) -> Option<&ChannelRegistration> {
        self.channels.iter().find(|r| &r.id() == id)
    }

    fn channel(&self, id: &ChannelId) -> Result<&Arc<dyn MessagingChannel>, ChannelError> {
        self.registration(id)
            .map(|r| &r.channel)
            .ok_or_else(|| ChannelError::UnknownChannel(id.clone()))
    }

    /// Connected channels, in routing-priority order.
    pub fn channel_ids(&self) -> Vec<ChannelId> {
        self.channels.iter().map(ChannelRegistration::id).collect()
    }

    pub fn is_connected(&self, id: &ChannelId) -> bool {
        self.registration(id).is_some()
    }

    pub fn has_webhook(&self, id: &ChannelId) -> bool {
        self.registration(id).is_some_and(|r| r.webhook.is_some())
    }

    pub fn feed(&self) -> &Arc<ConversationFeed> {
        &self.feed
    }

    /// Authenticate and parse one inbound HTTP request addressed to `channel`.
    pub async fn receive_webhook(
        &self,
        channel: &ChannelId,
        headers: &HeaderMap,
        body: &[u8],
    ) -> Result<WebhookOutcome, ChannelError> {
        let registration = self
            .registration(channel)
            .ok_or_else(|| ChannelError::UnknownChannel(channel.clone()))?;
        let receiver = registration.webhook.as_ref().ok_or_else(|| {
            ChannelError::Unsupported(format!("channel `{channel}` does not accept webhooks"))
        })?;

        let mut outcome = receiver.receive(headers, body).await?;
        // An adapter vouches for senders on its own channel only. This is what stops
        // a bug (or a compromised integration) in one adapter from impersonating
        // somebody on another.
        outcome.events.retain(|event| {
            let own = &event.sender.channel == channel;
            if !own {
                tracing::error!(
                    receiver = %channel,
                    claimed = %event.sender.channel,
                    "dropping an inbound event whose sender is on a different channel"
                );
            }
            own
        });
        Ok(outcome)
    }

    /// Note what a human said, for the dashboard transcript.
    pub async fn record_inbound(&self, event: &NormalizedEvent) {
        self.feed.record_inbound(event).await;
    }
}

#[async_trait]
impl MessageGateway for ChannelHub {
    fn resolve_address(
        &self,
        employee: &EmployeeProfile,
        preferred: Option<&ChannelId>,
    ) -> Option<ChannelAddress> {
        preferred
            .filter(|channel| self.is_connected(channel))
            .and_then(|channel| employee.address_on(channel))
            .or_else(|| {
                self.channels
                    .iter()
                    .find_map(|registration| employee.address_on(&registration.id()))
            })
    }

    fn can_deliver(&self, address: &ChannelAddress) -> bool {
        self.is_connected(&address.channel)
    }

    async fn send_text(&self, to: &ChannelAddress, text: &str) -> Result<(), ChannelError> {
        let channel = self.channel(&to.channel)?;
        let result = channel.send_text(&to.user_id, text).await;
        self.feed
            .record_outbound_text(to, text, result.is_ok())
            .await;
        result
    }

    async fn send_card(
        &self,
        to: &ChannelAddress,
        card: &OutboundCard,
    ) -> Result<(), ChannelError> {
        let channel = self.channel(&to.channel)?;
        let result = channel.send_card(&to.user_id, card).await;
        self.feed
            .record_outbound_card(to, card, result.is_ok())
            .await;
        result
    }

    async fn download_audio(
        &self,
        channel: &ChannelId,
        message_id: &str,
    ) -> Result<Vec<u8>, ChannelError> {
        self.channel(channel)?.download_audio(message_id).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use super::*;
    use crate::channels::base::WebhookReceiver;
    use crate::core::messaging::ApprovalCard;
    use crate::core::schemas::EmployeeRole;

    /// A channel that only remembers what it was asked to send.
    struct Recording {
        id: &'static str,
        sent: Mutex<Vec<(String, String)>>,
        fail: bool,
        /// Sender addresses its webhook claims to have seen.
        inbound: Vec<ChannelAddress>,
    }

    impl Recording {
        fn new(id: &'static str) -> Arc<Self> {
            Arc::new(Self {
                id,
                sent: Mutex::new(Vec::new()),
                fail: false,
                inbound: Vec::new(),
            })
        }

        fn sent(&self) -> Vec<(String, String)> {
            self.sent.lock().expect("lock").clone()
        }
    }

    #[async_trait]
    impl MessagingChannel for Recording {
        fn id(&self) -> ChannelId {
            ChannelId::new(self.id)
        }

        async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError> {
            if self.fail {
                return Err(ChannelError::Transport("down".into()));
            }
            self.sent
                .lock()
                .expect("lock")
                .push((user_id.to_string(), text.to_string()));
            Ok(())
        }

        async fn send_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError> {
            self.send_text(user_id, &format!("card:{}", card.task_id()))
                .await
        }
    }

    #[async_trait]
    impl WebhookReceiver for Recording {
        async fn receive(
            &self,
            headers: &HeaderMap,
            _body: &[u8],
        ) -> Result<WebhookOutcome, ChannelError> {
            if !headers.contains_key("x-test-auth") {
                return Err(ChannelError::Unauthorized("missing x-test-auth".into()));
            }
            Ok(WebhookOutcome::events(
                self.inbound
                    .iter()
                    .map(|sender| NormalizedEvent::text(sender.clone(), "hi"))
                    .collect(),
            ))
        }
    }

    fn employee(identities: &[(&str, &str)]) -> EmployeeProfile {
        EmployeeProfile {
            employee_id: "emp_a".into(),
            name: "A".into(),
            aliases: vec![],
            role: EmployeeRole::Staff,
            department: "d".into(),
            manager_id: None,
            channel_identities: identities
                .iter()
                .map(|(channel, user_id)| (ChannelId::new(channel), user_id.to_string()))
                .collect::<BTreeMap<_, _>>(),
            allowed_tools: vec![],
        }
    }

    fn hub_with(channels: Vec<ChannelRegistration>) -> ChannelHub {
        let mut hub = ChannelHub::new(Arc::new(ConversationFeed::new()));
        for registration in channels {
            hub.register(registration).expect("registers");
        }
        hub
    }

    #[tokio::test]
    async fn routes_each_message_to_the_channel_named_by_its_address() {
        let chat = Recording::new("chat");
        let pager = Recording::new("pager");
        let hub = hub_with(vec![
            ChannelRegistration::outbound_only(chat.clone()),
            ChannelRegistration::outbound_only(pager.clone()),
        ]);

        hub.send_text(&ChannelAddress::new("chat", "U1"), "to chat")
            .await
            .expect("sent");
        hub.send_card(
            &ChannelAddress::new("pager", "42"),
            &OutboundCard::Approval(ApprovalCard {
                task_id: "t1".into(),
                requester_name: "老闆".into(),
                objective: "o".into(),
                prep_findings: vec![],
                proposed_actions: vec![],
            }),
        )
        .await
        .expect("sent");

        assert_eq!(chat.sent(), vec![("U1".to_string(), "to chat".to_string())]);
        assert_eq!(
            pager.sent(),
            vec![("42".to_string(), "card:t1".to_string())]
        );

        // An address on a channel nobody registered is an error, not a silent drop.
        let nowhere = ChannelAddress::new("fax", "555");
        assert!(!hub.can_deliver(&nowhere));
        assert!(matches!(
            hub.send_text(&nowhere, "x").await,
            Err(ChannelError::UnknownChannel(_))
        ));
        assert!(matches!(
            hub.download_audio(&ChannelId::new("chat"), "m1").await,
            Err(ChannelError::Unsupported(_))
        ));

        // Everything that was handed to a channel is in the transcript.
        let transcript = hub.feed().messages().await;
        assert_eq!(
            transcript
                .iter()
                .map(|m| m.channel.as_str())
                .collect::<Vec<_>>(),
            vec!["chat", "pager"]
        );
    }

    #[tokio::test]
    async fn failed_deliveries_are_returned_and_marked_in_the_transcript() {
        let down = Arc::new(Recording {
            id: "chat",
            sent: Mutex::new(Vec::new()),
            fail: true,
            inbound: Vec::new(),
        });
        let hub = hub_with(vec![ChannelRegistration::outbound_only(down)]);
        let to = ChannelAddress::new("chat", "U1");
        assert!(hub.send_text(&to, "hello").await.is_err());
        let transcript = hub.feed().outbound_for(&to).await;
        assert_eq!(transcript.len(), 1);
        assert!(!transcript[0].delivered);
    }

    #[test]
    fn resolves_the_preferred_channel_then_falls_back_in_registration_order() {
        let hub = hub_with(vec![
            ChannelRegistration::outbound_only(Recording::new("chat")),
            ChannelRegistration::outbound_only(Recording::new("pager")),
        ]);
        let chat = ChannelId::new("chat");
        let pager = ChannelId::new("pager");
        let fax = ChannelId::new("fax");

        let both = employee(&[("chat", "U1"), ("pager", "42"), ("fax", "555")]);
        assert_eq!(
            hub.resolve_address(&both, Some(&pager)),
            Some(ChannelAddress::new("pager", "42"))
        );
        assert_eq!(
            hub.resolve_address(&both, None),
            Some(ChannelAddress::new("chat", "U1")),
            "first registered channel wins without a preference"
        );
        // Preferred channel is bound but not connected: fall back to one that is.
        assert_eq!(
            hub.resolve_address(&both, Some(&fax)),
            Some(ChannelAddress::new("chat", "U1"))
        );

        let pager_only = employee(&[("pager", "42")]);
        assert_eq!(
            hub.resolve_address(&pager_only, Some(&chat)),
            Some(ChannelAddress::new("pager", "42")),
            "not bound on the preferred channel: use the one they are on"
        );

        // Bound only on channels that are not connected, or on none at all.
        assert_eq!(
            hub.resolve_address(&employee(&[("fax", "555")]), None),
            None
        );
        assert_eq!(hub.resolve_address(&employee(&[]), Some(&chat)), None);
    }

    #[test]
    fn channel_ids_must_be_unique_and_non_empty() {
        let mut hub = hub_with(vec![ChannelRegistration::outbound_only(Recording::new(
            "chat",
        ))]);
        assert!(matches!(
            hub.register(ChannelRegistration::outbound_only(Recording::new("Chat"))),
            Err(ChannelError::Setup(_))
        ));
        assert!(matches!(
            hub.register(ChannelRegistration::outbound_only(Recording::new(" "))),
            Err(ChannelError::Setup(_))
        ));
        assert_eq!(hub.channel_ids(), vec![ChannelId::new("chat")]);
    }

    #[tokio::test]
    async fn webhooks_are_dispatched_by_channel_and_cannot_speak_for_another_channel() {
        let chat = Arc::new(Recording {
            id: "chat",
            sent: Mutex::new(Vec::new()),
            fail: false,
            inbound: vec![
                ChannelAddress::new("chat", "U1"),
                ChannelAddress::new("pager", "42"), // not this adapter's to vouch for
            ],
        });
        let hub = hub_with(vec![
            ChannelRegistration::with_webhook(chat),
            ChannelRegistration::outbound_only(Recording::new("pager")),
        ]);
        let chat_id = ChannelId::new("chat");
        assert!(hub.has_webhook(&chat_id));
        assert!(!hub.has_webhook(&ChannelId::new("pager")));

        let mut authed = HeaderMap::new();
        authed.insert("x-test-auth", "1".parse().expect("header value"));

        let outcome = hub
            .receive_webhook(&chat_id, &authed, b"{}")
            .await
            .expect("accepted");
        assert_eq!(
            outcome
                .events
                .iter()
                .map(|e| e.sender.to_string())
                .collect::<Vec<_>>(),
            vec!["chat:U1"]
        );

        assert!(matches!(
            hub.receive_webhook(&chat_id, &HeaderMap::new(), b"{}")
                .await,
            Err(ChannelError::Unauthorized(_))
        ));
        assert!(matches!(
            hub.receive_webhook(&ChannelId::new("pager"), &authed, b"{}")
                .await,
            Err(ChannelError::Unsupported(_))
        ));
        assert!(matches!(
            hub.receive_webhook(&ChannelId::new("fax"), &authed, b"{}")
                .await,
            Err(ChannelError::UnknownChannel(_))
        ));
    }
}
