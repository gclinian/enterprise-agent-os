//! Unified LLM port (`LlmClient`) and the OpenAI-compatible HTTP adapter.
//!
//! `OpenAiCompatibleClient` speaks the de-facto standard wire format
//! (`/chat/completions`, `/audio/transcriptions`), so one adapter covers OpenAI, the
//! Gemini OpenAI-compatible endpoint, LiteLLM, OpenRouter, Azure-style gateways, etc.
//! Agents depend only on the trait.

use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatRole {
    System,
    User,
    Assistant,
    Tool,
}

impl ChatRole {
    pub fn as_str(self) -> &'static str {
        match self {
            ChatRole::System => "system",
            ChatRole::User => "user",
            ChatRole::Assistant => "assistant",
            ChatRole::Tool => "tool",
        }
    }
}

/// A tool invocation requested by the model.
#[derive(Debug, Clone, PartialEq)]
pub struct LlmToolCall {
    pub id: String,
    pub name: String,
    /// Already decoded from the wire's JSON-string form.
    pub arguments: Value,
    /// Opaque vendor data that must be echoed back with the call (e.g. Gemini thought
    /// signatures). Never interpreted, only round-tripped.
    pub extra_content: Option<Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChatMessage {
    pub role: ChatRole,
    pub content: Option<String>,
    pub tool_calls: Vec<LlmToolCall>,
    pub tool_call_id: Option<String>,
}

impl ChatMessage {
    fn plain(role: ChatRole, content: impl Into<String>) -> Self {
        Self {
            role,
            content: Some(content.into()),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    pub fn system(content: impl Into<String>) -> Self {
        Self::plain(ChatRole::System, content)
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self::plain(ChatRole::User, content)
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self::plain(ChatRole::Assistant, content)
    }

    /// The assistant turn that requested tool calls (must precede their results).
    pub fn assistant_tool_calls(content: Option<String>, tool_calls: Vec<LlmToolCall>) -> Self {
        Self {
            role: ChatRole::Assistant,
            content,
            tool_calls,
            tool_call_id: None,
        }
    }

    pub fn tool_result(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: ChatRole::Tool,
            content: Some(content.into()),
            tool_calls: Vec::new(),
            tool_call_id: Some(tool_call_id.into()),
        }
    }
}

/// A callable function advertised to the model (OpenAI "function tool").
#[derive(Debug, Clone, PartialEq)]
pub struct LlmToolSpec {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct LlmResponse {
    pub content: Option<String>,
    pub tool_calls: Vec<LlmToolCall>,
    pub finish_reason: Option<String>,
}

#[derive(Debug, Error)]
pub enum LlmError {
    #[error("LLM request failed: {0}")]
    Transport(String),
    #[error("LLM API returned HTTP {status}: {body}")]
    Api { status: u16, body: String },
    #[error("LLM returned a malformed response: {0}")]
    Malformed(String),
    #[error("not supported by this LLM client: {0}")]
    Unsupported(String),
}

#[async_trait]
pub trait LlmClient: Send + Sync {
    /// One chat-completions round. `tools` may be empty. `json_mode` asks the provider
    /// to constrain output to a single JSON object.
    async fn chat_completion(
        &self,
        model: &str,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Result<LlmResponse, LlmError>;

    /// Speech-to-text for voice instructions.
    async fn transcribe_audio(
        &self,
        audio_bytes: Vec<u8>,
        filename: &str,
    ) -> Result<String, LlmError>;
}

/// Pull a JSON object out of model output that may be wrapped in prose or a Markdown
/// code fence. Providers without a strict JSON mode still work this way.
pub fn extract_json_object(text: &str) -> Option<Value> {
    let trimmed = text.trim();
    if let Ok(value @ Value::Object(_)) = serde_json::from_str::<Value>(trimmed) {
        return Some(value);
    }
    let start = trimmed.find('{')?;
    let end = trimmed.rfind('}')?;
    if end <= start {
        return None;
    }
    match serde_json::from_str::<Value>(&trimmed[start..=end]) {
        Ok(value @ Value::Object(_)) => Some(value),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// OpenAI-compatible adapter
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct OpenAiClientConfig {
    /// e.g. `https://api.openai.com/v1` or
    /// `https://generativelanguage.googleapis.com/v1beta/openai`.
    pub base_url: String,
    pub api_key: String,
    pub stt_model: String,
    /// Speech-to-text may live on a different endpoint than chat (e.g. Gemini for chat,
    /// OpenAI/Groq for Whisper). Defaults to the chat endpoint when `None`.
    pub stt_base_url: Option<String>,
    pub stt_api_key: Option<String>,
    pub timeout: Duration,
}

pub struct OpenAiCompatibleClient {
    http: reqwest::Client,
    config: OpenAiClientConfig,
}

const MAX_ERROR_BODY_CHARS: usize = 600;

impl OpenAiCompatibleClient {
    pub fn new(config: OpenAiClientConfig) -> Result<Self, LlmError> {
        let http = reqwest::Client::builder()
            .timeout(config.timeout)
            .build()
            .map_err(|e| LlmError::Transport(e.to_string()))?;
        Ok(Self { http, config })
    }

    fn endpoint(base_url: &str, path: &str) -> String {
        format!("{}/{}", base_url.trim_end_matches('/'), path)
    }

    fn wire_message(message: &ChatMessage) -> Value {
        let mut wire = json!({ "role": message.role.as_str() });
        match (&message.content, message.role) {
            (Some(content), _) => wire["content"] = Value::String(content.clone()),
            // An assistant turn that only carries tool calls has null content.
            (None, ChatRole::Assistant) => wire["content"] = Value::Null,
            (None, _) => wire["content"] = Value::String(String::new()),
        }
        if !message.tool_calls.is_empty() {
            wire["tool_calls"] = Value::Array(
                message
                    .tool_calls
                    .iter()
                    .map(|call| {
                        let mut wire_call = json!({
                            "id": call.id,
                            "type": "function",
                            "function": {
                                "name": call.name,
                                // The wire format carries arguments as a JSON string.
                                "arguments": call.arguments.to_string(),
                            },
                        });
                        if let Some(extra) = &call.extra_content {
                            wire_call["extra_content"] = extra.clone();
                        }
                        wire_call
                    })
                    .collect(),
            );
        }
        if let Some(tool_call_id) = &message.tool_call_id {
            wire["tool_call_id"] = Value::String(tool_call_id.clone());
        }
        wire
    }

    fn request_body(
        model: &str,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Value {
        let mut body = json!({
            "model": model,
            "messages": messages.iter().map(Self::wire_message).collect::<Vec<_>>(),
        });
        if !tools.is_empty() {
            body["tools"] = Value::Array(
                tools
                    .iter()
                    .map(|tool| {
                        json!({
                            "type": "function",
                            "function": {
                                "name": tool.name,
                                "description": tool.description,
                                "parameters": tool.parameters,
                            },
                        })
                    })
                    .collect(),
            );
        }
        if json_mode {
            body["response_format"] = json!({ "type": "json_object" });
        }
        body
    }

    fn parse_response(body: &str) -> Result<LlmResponse, LlmError> {
        let parsed: WireChatResponse =
            serde_json::from_str(body).map_err(|e| LlmError::Malformed(e.to_string()))?;
        let choice = parsed
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| LlmError::Malformed("response contained no choices".to_string()))?;

        let content = match choice.message.content {
            Some(Value::String(text)) if !text.trim().is_empty() => Some(text),
            // Some gateways return content as an array of typed parts.
            Some(Value::Array(parts)) => {
                let text: String = parts
                    .iter()
                    .filter_map(|part| part.get("text").and_then(Value::as_str))
                    .collect();
                (!text.trim().is_empty()).then_some(text)
            }
            _ => None,
        };

        let tool_calls = choice
            .message
            .tool_calls
            .unwrap_or_default()
            .into_iter()
            .map(|call| {
                let arguments = match call.function.arguments {
                    Some(Value::String(raw)) if raw.trim().is_empty() => json!({}),
                    Some(Value::String(raw)) => serde_json::from_str(&raw).map_err(|e| {
                        LlmError::Malformed(format!(
                            "tool call `{}` has non-JSON arguments: {e}",
                            call.function.name
                        ))
                    })?,
                    Some(Value::Null) | None => json!({}),
                    Some(other) => other,
                };
                Ok(LlmToolCall {
                    id: call
                        .id
                        .filter(|id| !id.is_empty())
                        .unwrap_or_else(|| format!("call_{}", Uuid::new_v4().simple())),
                    name: call.function.name,
                    arguments,
                    extra_content: call.extra_content,
                })
            })
            .collect::<Result<Vec<_>, LlmError>>()?;

        Ok(LlmResponse {
            content,
            tool_calls,
            finish_reason: choice.finish_reason,
        })
    }

    async fn read_success_body(response: reqwest::Response) -> Result<String, LlmError> {
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|e| LlmError::Transport(e.to_string()))?;
        if !status.is_success() {
            return Err(LlmError::Api {
                status: status.as_u16(),
                body: body.chars().take(MAX_ERROR_BODY_CHARS).collect(),
            });
        }
        Ok(body)
    }
}

#[derive(Debug, Deserialize)]
struct WireChatResponse {
    #[serde(default)]
    choices: Vec<WireChoice>,
}

#[derive(Debug, Deserialize)]
struct WireChoice {
    message: WireMessage,
    #[serde(default)]
    finish_reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct WireMessage {
    #[serde(default)]
    content: Option<Value>,
    #[serde(default)]
    tool_calls: Option<Vec<WireToolCall>>,
}

#[derive(Debug, Deserialize)]
struct WireToolCall {
    #[serde(default)]
    id: Option<String>,
    function: WireFunction,
    #[serde(default)]
    extra_content: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct WireFunction {
    name: String,
    #[serde(default)]
    arguments: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct WireTranscription {
    text: String,
}

fn audio_mime_type(filename: &str) -> &'static str {
    match filename
        .rsplit('.')
        .next()
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("m4a") | Some("mp4") => "audio/mp4",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("ogg") | Some("oga") => "audio/ogg",
        Some("webm") => "audio/webm",
        Some("aac") => "audio/aac",
        _ => "application/octet-stream",
    }
}

#[async_trait]
impl LlmClient for OpenAiCompatibleClient {
    async fn chat_completion(
        &self,
        model: &str,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Result<LlmResponse, LlmError> {
        let url = Self::endpoint(&self.config.base_url, "chat/completions");
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.config.api_key)
            .json(&Self::request_body(model, messages, tools, json_mode))
            .send()
            .await
            .map_err(|e| LlmError::Transport(e.to_string()))?;
        let body = Self::read_success_body(response).await?;
        Self::parse_response(&body)
    }

    async fn transcribe_audio(
        &self,
        audio_bytes: Vec<u8>,
        filename: &str,
    ) -> Result<String, LlmError> {
        let base_url = self
            .config
            .stt_base_url
            .as_deref()
            .unwrap_or(&self.config.base_url);
        let api_key = self
            .config
            .stt_api_key
            .as_deref()
            .unwrap_or(&self.config.api_key);

        let file = reqwest::multipart::Part::bytes(audio_bytes)
            .file_name(filename.to_string())
            .mime_str(audio_mime_type(filename))
            .map_err(|e| LlmError::Transport(e.to_string()))?;
        let form = reqwest::multipart::Form::new()
            .text("model", self.config.stt_model.clone())
            .part("file", file);

        let response = self
            .http
            .post(Self::endpoint(base_url, "audio/transcriptions"))
            .bearer_auth(api_key)
            .multipart(form)
            .send()
            .await
            .map_err(|e| LlmError::Transport(e.to_string()))?;
        let body = Self::read_success_body(response).await?;
        let parsed: WireTranscription =
            serde_json::from_str(&body).map_err(|e| LlmError::Malformed(e.to_string()))?;
        Ok(parsed.text.trim().to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_json_from_fenced_or_chatty_output() {
        assert_eq!(extract_json_object(r#"{"a":1}"#), Some(json!({"a": 1})));
        assert_eq!(
            extract_json_object("```json\n{\"a\": {\"b\": [1, 2]}}\n```"),
            Some(json!({"a": {"b": [1, 2]}}))
        );
        assert_eq!(
            extract_json_object("好的，以下是結果：{\"ok\": true} 請查收。"),
            Some(json!({"ok": true}))
        );
        assert_eq!(extract_json_object("沒有 JSON"), None);
        assert_eq!(extract_json_object("[1, 2, 3]"), None);
        assert_eq!(extract_json_object("} backwards {"), None);
    }

    #[test]
    fn request_body_follows_the_openai_wire_format() {
        let messages = vec![
            ChatMessage::system("sys"),
            ChatMessage::user("hi"),
            ChatMessage::assistant_tool_calls(
                None,
                vec![LlmToolCall {
                    id: "call_1".into(),
                    name: "query_crm_quotes".into(),
                    arguments: json!({"client_name": "大安科技"}),
                    extra_content: Some(json!({"google": {"thought_signature": "sig"}})),
                }],
            ),
            ChatMessage::tool_result("call_1", "{\"matches\":[]}"),
        ];
        let tools = vec![LlmToolSpec {
            name: "query_crm_quotes".into(),
            description: "desc".into(),
            parameters: json!({"type": "object"}),
        }];
        let body = OpenAiCompatibleClient::request_body("gpt-test", &messages, &tools, true);

        assert_eq!(body["model"], "gpt-test");
        assert_eq!(body["response_format"]["type"], "json_object");
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["tools"][0]["function"]["name"], "query_crm_quotes");
        assert_eq!(body["messages"][2]["content"], Value::Null);
        let call = &body["messages"][2]["tool_calls"][0];
        assert_eq!(
            call["function"]["arguments"],
            "{\"client_name\":\"大安科技\"}"
        );
        assert_eq!(call["extra_content"]["google"]["thought_signature"], "sig");
        assert_eq!(body["messages"][3]["role"], "tool");
        assert_eq!(body["messages"][3]["tool_call_id"], "call_1");

        let plain = OpenAiCompatibleClient::request_body("m", &messages[..2], &[], false);
        assert!(plain.get("tools").is_none());
        assert!(plain.get("response_format").is_none());
    }

    #[test]
    fn parses_tool_calls_and_text_responses() {
        let tool_response = r#"{"choices":[{"finish_reason":"tool_calls","message":{"role":"assistant","content":null,
            "tool_calls":[{"id":"call_9","type":"function","function":{"name":"check_calendar","arguments":"{\"employee_id\":\"emp_ming\"}"}},
                          {"id":"","type":"function","function":{"name":"noop","arguments":""}}]}}]}"#;
        let parsed = OpenAiCompatibleClient::parse_response(tool_response).expect("ok");
        assert_eq!(parsed.content, None);
        assert_eq!(parsed.tool_calls.len(), 2);
        assert_eq!(parsed.tool_calls[0].id, "call_9");
        assert_eq!(parsed.tool_calls[0].arguments["employee_id"], "emp_ming");
        assert!(
            parsed.tool_calls[1].id.starts_with("call_"),
            "missing ids are generated"
        );
        assert_eq!(parsed.tool_calls[1].arguments, json!({}));

        let text_response = r#"{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"完成"}}]}"#;
        let parsed = OpenAiCompatibleClient::parse_response(text_response).expect("ok");
        assert_eq!(parsed.content.as_deref(), Some("完成"));
        assert!(parsed.tool_calls.is_empty());

        assert!(matches!(
            OpenAiCompatibleClient::parse_response(r#"{"choices":[]}"#),
            Err(LlmError::Malformed(_))
        ));
        assert!(matches!(
            OpenAiCompatibleClient::parse_response("<html>bad gateway</html>"),
            Err(LlmError::Malformed(_))
        ));
    }

    #[test]
    fn endpoint_joining_tolerates_trailing_slashes() {
        assert_eq!(
            OpenAiCompatibleClient::endpoint("https://api.openai.com/v1/", "chat/completions"),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(audio_mime_type("voice.M4A"), "audio/mp4");
        assert_eq!(audio_mime_type("noext"), "application/octet-stream");
    }
}
