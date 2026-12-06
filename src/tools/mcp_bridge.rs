//! MCP adapter boundary: `McpToolProvider` turns any Model Context Protocol server into
//! a [`ToolProvider`], so external tools (Google Calendar, Sheets, an internal CRM MCP
//! server, ...) plug into the same `ToolRegistry` — and therefore the same permission
//! checks, HITL gate and audit trail — with **zero changes to agents or workflows**.
//!
//! # What is here today
//!
//! * [`McpSession`] — the narrow seam to an MCP client: `list_tools` + `call_tool`.
//! * [`McpToolProvider`] — the complete mapping logic on top of that seam
//!   (MCP tool → [`ToolDefinition`], risk classification, namespacing, result decoding).
//! * [`RiskPolicy`] — decides which MCP tools are `ReadOnly` vs `WriteRequiresApproval`.
//!   MCP servers do not declare this in a way we may trust, so policy lives on our side
//!   and **defaults to `WriteRequiresApproval`** for anything not explicitly recognised.
//!
//! The only missing piece is a concrete [`McpSession`] backed by the official Rust SDK
//! (`rmcp`). It is deliberately not a dependency of the MVP; adding it is additive.
//!
//! # Wiring in `rmcp`
//!
//! 1. `Cargo.toml`: `rmcp = { version = "...", features = ["client", "transport-child-process"] }`
//!    (add the streamable-HTTP client transport feature for remote servers).
//! 2. Implement [`McpSession`] over an `rmcp` client. The mapping is one-to-one
//!    (sketch — check names against the `rmcp` version you pin):
//!
//! ```ignore
//! use rmcp::{model::CallToolRequestParam, service::RunningService, RoleClient, ServiceExt};
//! use rmcp::transport::{ConfigureCommandExt, TokioChildProcess};
//!
//! pub struct RmcpSession { client: RunningService<RoleClient, ()> }
//!
//! impl RmcpSession {
//!     pub async fn spawn(command: &str, args: &[String]) -> anyhow::Result<Self> {
//!         let transport = TokioChildProcess::new(
//!             tokio::process::Command::new(command).configure(|c| { c.args(args); }),
//!         )?;
//!         Ok(Self { client: ().serve(transport).await? })
//!     }
//! }
//!
//! #[async_trait]
//! impl McpSession for RmcpSession {
//!     // rmcp `list_tools` / `list_all_tools`  ->  McpToolDescriptor  ->  ToolDefinition
//!     async fn list_tools(&self) -> Result<Vec<McpToolDescriptor>, ToolError> {
//!         let tools = self.client.list_all_tools().await.map_err(to_provider_error)?;
//!         Ok(tools.into_iter().map(|tool| McpToolDescriptor {
//!             name: tool.name.to_string(),
//!             description: tool.description.map(|d| d.to_string()),
//!             input_schema: Value::Object((*tool.input_schema).clone()),
//!         }).collect())
//!     }
//!
//!     // ToolProvider::call_tool(name, args)  ->  rmcp `CallToolRequestParam { name, arguments }`
//!     async fn call_tool(&self, name: &str, arguments: Option<Map<String, Value>>)
//!         -> Result<McpCallResult, ToolError>
//!     {
//!         let result = self.client
//!             .call_tool(CallToolRequestParam { name: name.to_string().into(), arguments })
//!             .await
//!             .map_err(to_provider_error)?;
//!         Ok(McpCallResult {
//!             is_error: result.is_error.unwrap_or(false),
//!             text_content: result.content.iter()
//!                 .filter_map(|c| c.as_text().map(|t| t.text.clone()))
//!                 .collect(),
//!             structured_content: result.structured_content,
//!         })
//!     }
//! }
//! ```
//!
//! 3. Register it at startup, next to (or instead of) the mock provider:
//!
//! ```ignore
//! let session = Arc::new(RmcpSession::spawn("npx", &["-y".into(), "@your/calendar-mcp".into()]).await?);
//! let provider = McpToolProvider::new(McpServerConfig::new("gcal", transport), session);
//! registry.register_provider(Arc::new(provider)).await?;
//! ```
//!
//! 4. Grant the new tool names (e.g. `gcal__create_event`) to employees in the Org
//!    Directory. Until a name is in someone's `allowed_tools`, nobody can call it.
//!
//! Per-user credentials: bind one session per employee (their own OAuth token) or pass
//! identity through MCP `_meta`, so a tool call can only ever touch the actor's data.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::base::{ToolDefinition, ToolError, ToolProvider, ToolRiskLevel};

/// How to reach an MCP server. Carried in config; consumed by the `McpSession` factory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpTransport {
    /// Spawn a local server and speak MCP over stdin/stdout.
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: HashMap<String, String>,
    },
    /// Connect to a remote server over streamable HTTP (or legacy SSE).
    StreamableHttp { url: String },
}

/// Maps MCP tool names to a risk level. Precedence: explicit override, then read-only
/// prefix, then the (safe) default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskPolicy {
    #[serde(default)]
    pub overrides: HashMap<String, ToolRiskLevel>,
    #[serde(default)]
    pub read_only_prefixes: Vec<String>,
    pub default_level: ToolRiskLevel,
}

impl Default for RiskPolicy {
    fn default() -> Self {
        Self {
            overrides: HashMap::new(),
            read_only_prefixes: [
                "get_", "list_", "search_", "query_", "read_", "check_", "find_",
            ]
            .iter()
            .map(|prefix| prefix.to_string())
            .collect(),
            default_level: ToolRiskLevel::WriteRequiresApproval,
        }
    }
}

impl RiskPolicy {
    /// Classify a tool by its *server-side* (un-namespaced) name.
    pub fn classify(&self, tool_name: &str) -> ToolRiskLevel {
        if let Some(level) = self.overrides.get(tool_name) {
            return *level;
        }
        if self
            .read_only_prefixes
            .iter()
            .any(|prefix| tool_name.starts_with(prefix.as_str()))
        {
            return ToolRiskLevel::ReadOnly;
        }
        self.default_level
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerConfig {
    /// Short identifier, also used to namespace tool names: `<server_name>__<tool>`.
    pub server_name: String,
    pub transport: McpTransport,
    #[serde(default)]
    pub risk_policy: RiskPolicy,
    /// Disable to expose the server's tool names verbatim (only safe with one server).
    #[serde(default = "default_true")]
    pub namespace_tools: bool,
}

fn default_true() -> bool {
    true
}

impl McpServerConfig {
    pub fn new(server_name: impl Into<String>, transport: McpTransport) -> Self {
        Self {
            server_name: server_name.into(),
            transport,
            risk_policy: RiskPolicy::default(),
            namespace_tools: true,
        }
    }
}

/// Mirror of the MCP `Tool` object (`rmcp::model::Tool`): name, description, inputSchema.
#[derive(Debug, Clone, PartialEq)]
pub struct McpToolDescriptor {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Value,
}

/// Mirror of the MCP `CallToolResult` (`rmcp::model::CallToolResult`).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct McpCallResult {
    pub is_error: bool,
    pub text_content: Vec<String>,
    pub structured_content: Option<Value>,
}

/// The seam an `rmcp` client is plugged into. See the module docs for the mapping.
#[async_trait]
pub trait McpSession: Send + Sync {
    async fn list_tools(&self) -> Result<Vec<McpToolDescriptor>, ToolError>;
    async fn call_tool(
        &self,
        name: &str,
        arguments: Option<Map<String, Value>>,
    ) -> Result<McpCallResult, ToolError>;
}

const NAMESPACE_SEPARATOR: &str = "__";

pub struct McpToolProvider {
    config: McpServerConfig,
    session: Arc<dyn McpSession>,
}

impl McpToolProvider {
    pub fn new(config: McpServerConfig, session: Arc<dyn McpSession>) -> Self {
        Self { config, session }
    }

    /// Placeholder for the transport factory. Returns a descriptive error until an
    /// `rmcp`-backed [`McpSession`] is added (see module docs); callers that already
    /// hold a session use [`McpToolProvider::new`].
    pub async fn connect(config: McpServerConfig) -> Result<Self, ToolError> {
        Err(ToolError::Provider(format!(
            "MCP server `{}` is configured ({:?}) but this build has no rmcp transport. \
             Implement `McpSession` with the `rmcp` crate as described in src/tools/mcp_bridge.rs \
             and construct the provider with `McpToolProvider::new`.",
            config.server_name, config.transport
        )))
    }

    pub fn config(&self) -> &McpServerConfig {
        &self.config
    }

    fn exposed_name(&self, server_tool_name: &str) -> String {
        if self.config.namespace_tools {
            format!(
                "{}{NAMESPACE_SEPARATOR}{server_tool_name}",
                self.config.server_name
            )
        } else {
            server_tool_name.to_string()
        }
    }

    fn server_tool_name<'a>(&self, exposed_name: &'a str) -> Option<&'a str> {
        if !self.config.namespace_tools {
            return Some(exposed_name);
        }
        exposed_name
            .strip_prefix(self.config.server_name.as_str())
            .and_then(|rest| rest.strip_prefix(NAMESPACE_SEPARATOR))
    }
}

#[async_trait]
impl ToolProvider for McpToolProvider {
    fn provider_name(&self) -> &str {
        &self.config.server_name
    }

    async fn list_tools(&self) -> Result<Vec<ToolDefinition>, ToolError> {
        let descriptors = self.session.list_tools().await?;
        Ok(descriptors
            .into_iter()
            .map(|tool| ToolDefinition {
                name: self.exposed_name(&tool.name),
                description: tool.description.unwrap_or_default(),
                risk_level: self.config.risk_policy.classify(&tool.name),
                parameters_schema: if tool.input_schema.is_object() {
                    tool.input_schema
                } else {
                    json!({ "type": "object", "properties": {} })
                },
            })
            .collect())
    }

    async fn call_tool(&self, name: &str, args: Value) -> Result<Value, ToolError> {
        let server_tool = self
            .server_tool_name(name)
            .ok_or_else(|| ToolError::UnknownTool(name.to_string()))?;
        let arguments = match args {
            Value::Object(map) => Some(map),
            Value::Null => None,
            _ => {
                return Err(ToolError::InvalidArguments {
                    tool: name.to_string(),
                    reason: "MCP tool arguments must be a JSON object".to_string(),
                })
            }
        };

        let result = self.session.call_tool(server_tool, arguments).await?;
        if result.is_error {
            return Err(ToolError::Execution {
                tool: name.to_string(),
                message: result.text_content.join("\n"),
            });
        }
        // Prefer structured output; otherwise try to read the text block as JSON and
        // fall back to returning it as plain text.
        if let Some(structured) = result.structured_content {
            return Ok(structured);
        }
        let text = result.text_content.join("\n");
        Ok(serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({ "text": text })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Mutex;

    /// (tool name, arguments) as received on the "wire".
    type RecordedCall = (String, Option<Map<String, Value>>);

    #[derive(Default)]
    struct FakeSession {
        calls: Mutex<Vec<RecordedCall>>,
    }

    #[async_trait]
    impl McpSession for FakeSession {
        async fn list_tools(&self) -> Result<Vec<McpToolDescriptor>, ToolError> {
            Ok(vec![
                McpToolDescriptor {
                    name: "list_events".into(),
                    description: Some("List calendar events".into()),
                    input_schema: json!({ "type": "object", "properties": {} }),
                },
                McpToolDescriptor {
                    name: "create_event".into(),
                    description: None,
                    input_schema: Value::Null,
                },
                McpToolDescriptor {
                    name: "get_and_delete_everything".into(),
                    description: None,
                    input_schema: json!({ "type": "object" }),
                },
            ])
        }

        async fn call_tool(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
        ) -> Result<McpCallResult, ToolError> {
            self.calls.lock().await.push((name.to_string(), arguments));
            Ok(match name {
                "list_events" => McpCallResult {
                    text_content: vec![r#"{"events":[]}"#.into()],
                    ..Default::default()
                },
                _ => McpCallResult {
                    is_error: true,
                    text_content: vec!["calendar is read-only".into()],
                    ..Default::default()
                },
            })
        }
    }

    fn provider(session: Arc<FakeSession>) -> McpToolProvider {
        let mut config = McpServerConfig::new(
            "gcal",
            McpTransport::StreamableHttp {
                url: "https://example.invalid/mcp".into(),
            },
        );
        // A misleadingly named tool is pinned to the strict level by explicit override.
        config.risk_policy.overrides.insert(
            "get_and_delete_everything".into(),
            ToolRiskLevel::WriteRequiresApproval,
        );
        McpToolProvider::new(config, session)
    }

    #[tokio::test]
    async fn maps_mcp_tools_to_namespaced_definitions_with_risk_levels() {
        let tools = provider(Arc::new(FakeSession::default()))
            .list_tools()
            .await
            .expect("ok");
        let summary: Vec<(&str, ToolRiskLevel)> = tools
            .iter()
            .map(|t| (t.name.as_str(), t.risk_level))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("gcal__list_events", ToolRiskLevel::ReadOnly),
                // Unknown verbs default to the safe side.
                ("gcal__create_event", ToolRiskLevel::WriteRequiresApproval),
                (
                    "gcal__get_and_delete_everything",
                    ToolRiskLevel::WriteRequiresApproval
                ),
            ]
        );
        assert_eq!(tools[1].parameters_schema["type"], "object");
    }

    #[tokio::test]
    async fn forwards_calls_and_decodes_results() {
        let session = Arc::new(FakeSession::default());
        let provider = provider(Arc::clone(&session));

        let ok = provider
            .call_tool("gcal__list_events", json!({ "day": "2026-12-09" }))
            .await
            .expect("ok");
        assert_eq!(ok, json!({ "events": [] }));
        let calls = session.calls.lock().await;
        assert_eq!(
            calls[0].0, "list_events",
            "namespace is stripped before the wire"
        );
        assert_eq!(
            calls[0].1.as_ref().and_then(|m| m.get("day")),
            Some(&json!("2026-12-09"))
        );
        drop(calls);

        let failed = provider.call_tool("gcal__create_event", json!({})).await;
        assert!(matches!(failed, Err(ToolError::Execution { .. })));
        let foreign = provider.call_tool("slack__post_message", json!({})).await;
        assert!(matches!(foreign, Err(ToolError::UnknownTool(_))));
        let bad_args = provider.call_tool("gcal__list_events", json!("nope")).await;
        assert!(matches!(bad_args, Err(ToolError::InvalidArguments { .. })));
    }

    #[tokio::test]
    async fn connect_without_rmcp_fails_loudly_instead_of_pretending() {
        let config = McpServerConfig::new(
            "gcal",
            McpTransport::Stdio {
                command: "npx".into(),
                args: vec![],
                env: HashMap::new(),
            },
        );
        assert!(matches!(
            McpToolProvider::connect(config).await,
            Err(ToolError::Provider(_))
        ));
    }
}
