//! LINE Messaging API adapter, implemented directly on `reqwest` (no third-party SDK).
//!
//! * Inbound: verify `X-Line-Signature` (HMAC-SHA256 over the raw body, base64) and
//!   reduce webhook events to channel-agnostic [`NormalizedEvent`]s.
//! * Outbound: push text / Flex messages, download voice message content.

use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::Sha256;

use super::base::{ChannelError, MessagingChannel, OutboundCard};
use super::flex_templates;
use crate::core::schemas::NormalizedEvent;

pub const LINE_API_BASE: &str = "https://api.line.me";
pub const LINE_DATA_API_BASE: &str = "https://api-data.line.me";
pub const SIGNATURE_HEADER: &str = "x-line-signature";

/// LINE limits: 5000 characters per text message, 400 per Flex `altText`.
const MAX_TEXT_CHARS: usize = 5000;
const MAX_ALT_TEXT_CHARS: usize = 400;
const MAX_ERROR_BODY_CHARS: usize = 600;

type HmacSha256 = Hmac<Sha256>;

pub struct LineChannelAdapter {
    http: reqwest::Client,
    channel_secret: String,
    access_token: String,
    api_base: String,
    data_api_base: String,
}

fn clip_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut clipped: String = text.chars().take(max_chars.saturating_sub(1)).collect();
    clipped.push('…');
    clipped
}

impl LineChannelAdapter {
    pub fn new(
        channel_secret: impl Into<String>,
        access_token: impl Into<String>,
    ) -> Result<Self, ChannelError> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| ChannelError::Transport(e.to_string()))?;
        Ok(Self {
            http,
            channel_secret: channel_secret.into(),
            access_token: access_token.into(),
            api_base: LINE_API_BASE.to_string(),
            data_api_base: LINE_DATA_API_BASE.to_string(),
        })
    }

    /// Point the adapter at different hosts (a local stub in tests, a proxy in prod).
    pub fn with_endpoints(
        mut self,
        api_base: impl Into<String>,
        data_api_base: impl Into<String>,
    ) -> Self {
        self.api_base = api_base.into().trim_end_matches('/').to_string();
        self.data_api_base = data_api_base.into().trim_end_matches('/').to_string();
        self
    }

    /// Compute the signature LINE would send for `body` (base64 of HMAC-SHA256).
    pub fn sign(&self, body: &[u8]) -> Option<String> {
        let mut mac = HmacSha256::new_from_slice(self.channel_secret.as_bytes()).ok()?;
        mac.update(body);
        Some(BASE64.encode(mac.finalize().into_bytes()))
    }

    /// Verify `X-Line-Signature` against the **raw** request body. The comparison is
    /// constant-time (`Mac::verify_slice`). Any malformed input is simply "not valid".
    pub fn verify_signature(&self, body: &[u8], signature_header: &str) -> bool {
        let Ok(expected) = BASE64.decode(signature_header.trim()) else {
            return false;
        };
        let Ok(mut mac) = HmacSha256::new_from_slice(self.channel_secret.as_bytes()) else {
            return false;
        };
        mac.update(body);
        mac.verify_slice(&expected).is_ok()
    }

    /// Turn a verified webhook body into normalized events. Events this MVP does not
    /// act on (stickers, images, group joins, ...) are skipped, not errors.
    pub fn parse_webhook(&self, body: &[u8]) -> Result<Vec<NormalizedEvent>, ChannelError> {
        let payload: WebhookBody = serde_json::from_slice(body)
            .map_err(|e| ChannelError::InvalidPayload(e.to_string()))?;

        let mut events = Vec::new();
        for event in payload.events {
            let Some(user_id) = event.source.and_then(|s| s.user_id) else {
                tracing::debug!(event_type = %event.kind, "LINE event without a userId, skipping");
                continue;
            };
            // Always surface the sender id: this is how real LINE user ids get copied
            // into `.env` (BOSS_LINE_USER_ID / STAFF_MING_LINE_USER_ID) during setup.
            tracing::info!(
                user_id = %user_id,
                event_type = %event.kind,
                "LINE webhook event received (copy this userId into .env to bind an employee)"
            );

            match (event.kind.as_str(), event.message, event.postback) {
                ("message", Some(message), _) => match (message.kind.as_str(), message.text) {
                    ("text", Some(text)) => events.push(NormalizedEvent::text(user_id, text)),
                    ("audio", _) => events.push(NormalizedEvent::audio(user_id, message.id)),
                    (other, _) => {
                        tracing::debug!(message_type = other, "unsupported LINE message type")
                    }
                },
                ("postback", _, Some(postback)) => {
                    match NormalizedEvent::from_postback_data(user_id, &postback.data) {
                        Ok(event) => events.push(event),
                        Err(error) => tracing::warn!(%error, "ignoring unrecognised postback"),
                    }
                }
                _ => {}
            }
        }
        Ok(events)
    }

    async fn push(&self, user_id: &str, message: Value) -> Result<(), ChannelError> {
        let response = self
            .http
            .post(format!("{}/v2/bot/message/push", self.api_base))
            .bearer_auth(&self.access_token)
            .json(&json!({ "to": user_id, "messages": [message] }))
            .send()
            .await
            .map_err(|e| ChannelError::Transport(e.to_string()))?;
        Self::ensure_success(response).await.map(|_| ())
    }

    async fn ensure_success(
        response: reqwest::Response,
    ) -> Result<reqwest::Response, ChannelError> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let body = response.text().await.unwrap_or_default();
        Err(ChannelError::Api {
            status: status.as_u16(),
            body: body.chars().take(MAX_ERROR_BODY_CHARS).collect(),
        })
    }
}

#[derive(Debug, Deserialize)]
struct WebhookBody {
    #[serde(default)]
    events: Vec<WebhookEvent>,
}

#[derive(Debug, Deserialize)]
struct WebhookEvent {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    source: Option<WebhookSource>,
    #[serde(default)]
    message: Option<WebhookMessage>,
    #[serde(default)]
    postback: Option<WebhookPostback>,
}

#[derive(Debug, Deserialize)]
struct WebhookSource {
    #[serde(rename = "userId", default)]
    user_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WebhookMessage {
    #[serde(rename = "type")]
    kind: String,
    id: String,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WebhookPostback {
    data: String,
}

#[async_trait]
impl MessagingChannel for LineChannelAdapter {
    fn name(&self) -> &str {
        "line"
    }

    async fn send_text(&self, user_id: &str, text: &str) -> Result<(), ChannelError> {
        self.push(
            user_id,
            json!({ "type": "text", "text": clip_chars(text, MAX_TEXT_CHARS) }),
        )
        .await
    }

    async fn send_flex_card(&self, user_id: &str, card: &OutboundCard) -> Result<(), ChannelError> {
        self.push(
            user_id,
            json!({
                "type": "flex",
                "altText": clip_chars(&card.alt_text(), MAX_ALT_TEXT_CHARS),
                "contents": flex_templates::render(card),
            }),
        )
        .await
    }

    async fn download_audio(&self, message_id: &str) -> Result<Vec<u8>, ChannelError> {
        // Message ids are numeric; refuse anything that could alter the URL path.
        if message_id.is_empty() || !message_id.chars().all(|c| c.is_ascii_alphanumeric()) {
            return Err(ChannelError::InvalidPayload(format!(
                "invalid message id `{message_id}`"
            )));
        }
        let response = self
            .http
            .get(format!(
                "{}/v2/bot/message/{}/content",
                self.data_api_base, message_id
            ))
            .bearer_auth(&self.access_token)
            .send()
            .await
            .map_err(|e| ChannelError::Transport(e.to_string()))?;
        let response = Self::ensure_success(response).await?;
        let bytes = response
            .bytes()
            .await
            .map_err(|e| ChannelError::Transport(e.to_string()))?;
        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::schemas::{EventPayload, PostbackAction};

    fn adapter() -> LineChannelAdapter {
        LineChannelAdapter::new("test-channel-secret", "test-token").expect("client builds")
    }

    #[test]
    fn verifies_signature_against_an_independent_reference_vector() {
        // Reference computed with OpenSSL, not with this code:
        //   printf '%s' '{"destination":"Ubot","events":[]}' \
        //     | openssl dgst -sha256 -hmac 'test-channel-secret' -binary | base64
        let body = br#"{"destination":"Ubot","events":[]}"#;
        let reference = "TlnF/Xv/Z3lzwCsHyXtCwY2R23oMS5i9ILHIu4RMovc=";
        let adapter = adapter();

        assert!(adapter.verify_signature(body, reference));
        assert_eq!(adapter.sign(body).as_deref(), Some(reference));

        // Any change to body, signature or secret must fail.
        assert!(!adapter.verify_signature(br#"{"destination":"Ubot","events":[] }"#, reference));
        assert!(!adapter.verify_signature(body, "TlnF/Xv/Z3lzwCsHyXtCwY2R23oMS5i9ILHIu4RMovd="));
        assert!(!adapter.verify_signature(body, "not base64 !!"));
        assert!(!adapter.verify_signature(body, ""));
        let other = LineChannelAdapter::new("another-secret", "t").expect("client builds");
        assert!(!other.verify_signature(body, reference));
    }

    #[test]
    fn parses_text_audio_and_postback_events() {
        let body = json!({
            "destination": "Ubot",
            "events": [
                { "type": "message", "source": { "type": "user", "userId": "Uboss" },
                  "message": { "type": "text", "id": "100", "text": "請小明確認報價" } },
                { "type": "message", "source": { "type": "user", "userId": "Uboss" },
                  "message": { "type": "audio", "id": "200", "duration": 4000,
                               "contentProvider": { "type": "line" } } },
                { "type": "postback", "source": { "type": "user", "userId": "Uming" },
                  "postback": { "data": "action=approve&task_id=task-9" } },
                { "type": "message", "source": { "type": "user", "userId": "Uming" },
                  "message": { "type": "sticker", "id": "300" } },
                { "type": "postback", "source": { "type": "user", "userId": "Uming" },
                  "postback": { "data": "action=launch_missiles" } },
                { "type": "follow", "source": { "type": "user", "userId": "Unew" } },
                { "type": "join", "source": { "type": "group", "groupId": "G1" } }
            ]
        })
        .to_string();

        let events = adapter().parse_webhook(body.as_bytes()).expect("parses");
        assert_eq!(events.len(), 3, "unsupported events are skipped");
        assert_eq!(events[0], NormalizedEvent::text("Uboss", "請小明確認報價"));
        assert_eq!(events[1], NormalizedEvent::audio("Uboss", "200"));
        assert_eq!(
            events[2].payload,
            EventPayload::Postback {
                action: PostbackAction::Approve,
                task_id: "task-9".into(),
                comment: None
            }
        );
        assert_eq!(events[2].sender_channel_id, "Uming");
    }

    #[test]
    fn empty_and_invalid_webhook_bodies() {
        // LINE's "Verify" button posts an empty event list.
        assert!(adapter()
            .parse_webhook(br#"{"destination":"Ubot","events":[]}"#)
            .expect("ok")
            .is_empty());
        assert!(matches!(
            adapter().parse_webhook(b"not json"),
            Err(ChannelError::InvalidPayload(_))
        ));
    }

    #[tokio::test]
    async fn audio_download_rejects_path_like_message_ids() {
        let result = adapter().download_audio("../../v2/bot/info").await;
        assert!(matches!(result, Err(ChannelError::InvalidPayload(_))));
    }

    #[test]
    fn long_text_is_clipped_to_line_limits() {
        let long = "字".repeat(6000);
        let clipped = clip_chars(&long, MAX_TEXT_CHARS);
        assert_eq!(clipped.chars().count(), MAX_TEXT_CHARS);
        assert!(clipped.ends_with('…'));
        assert_eq!(clip_chars("短", MAX_TEXT_CHARS), "短");
    }
}
