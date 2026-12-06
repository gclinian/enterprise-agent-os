//! `ModelRouter`: picks the model for each job so agents ask for a *tier*, not a model
//! name. Supervisor work (intent parsing, executive summaries) gets the stronger model;
//! the high-volume Personal Agent loop gets the cheaper one; speech goes to STT.

use std::sync::Arc;

use super::client::{ChatMessage, LlmClient, LlmError, LlmResponse, LlmToolSpec};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModelTier {
    Supervisor,
    Staff,
}

#[derive(Clone)]
pub struct ModelRouter {
    client: Arc<dyn LlmClient>,
    supervisor_model: String,
    staff_model: String,
    stt_model: String,
}

impl ModelRouter {
    pub fn new(
        client: Arc<dyn LlmClient>,
        supervisor_model: impl Into<String>,
        staff_model: impl Into<String>,
        stt_model: impl Into<String>,
    ) -> Self {
        Self {
            client,
            supervisor_model: supervisor_model.into(),
            staff_model: staff_model.into(),
            stt_model: stt_model.into(),
        }
    }

    pub fn model_for(&self, tier: ModelTier) -> &str {
        match tier {
            ModelTier::Supervisor => &self.supervisor_model,
            ModelTier::Staff => &self.staff_model,
        }
    }

    pub fn stt_model(&self) -> &str {
        &self.stt_model
    }

    pub async fn chat(
        &self,
        tier: ModelTier,
        messages: &[ChatMessage],
        tools: &[LlmToolSpec],
        json_mode: bool,
    ) -> Result<LlmResponse, LlmError> {
        let model = self.model_for(tier);
        tracing::debug!(
            ?tier,
            model,
            messages = messages.len(),
            tools = tools.len(),
            "llm call"
        );
        self.client
            .chat_completion(model, messages, tools, json_mode)
            .await
    }

    /// Speech-to-text through the configured `STT_MODEL`.
    pub async fn transcribe(
        &self,
        audio_bytes: Vec<u8>,
        filename: &str,
    ) -> Result<String, LlmError> {
        tracing::debug!(model = %self.stt_model, bytes = audio_bytes.len(), "stt call");
        self.client.transcribe_audio(audio_bytes, filename).await
    }
}
