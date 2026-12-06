//! LLM layer: the vendor-neutral `LlmClient` port, the OpenAI-compatible adapter, the
//! tier-based `ModelRouter`, and a scripted offline client for key-less demos.

pub mod client;
pub mod offline;
pub mod router;

pub use client::{
    extract_json_object, ChatMessage, ChatRole, LlmClient, LlmError, LlmResponse, LlmToolCall,
    LlmToolSpec, OpenAiClientConfig, OpenAiCompatibleClient,
};
pub use offline::OfflineDemoLlmClient;
pub use router::{ModelRouter, ModelTier};
