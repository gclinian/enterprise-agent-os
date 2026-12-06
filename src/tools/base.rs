//! Permission-aware tool layer.
//!
//! Agents never talk to a tool backend directly. Every call goes through
//! [`ToolRegistry::execute`], which enforces three invariants that no prompt can talk
//! its way around:
//!
//! 1. **Authorization** — the tool must be in the caller's `allowed_tools`.
//! 2. **HITL gate** — a `WriteRequiresApproval` tool only runs with `approval_granted`.
//! 3. **Audit** — every attempt (permitted, denied, blocked, failed) is recorded.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

use crate::core::audit::{action, status, AuditEvent, AuditLogger};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ToolRiskLevel {
    /// Safe to run during autonomous prep work.
    ReadOnly,
    /// Changes the outside world; requires explicit human approval first.
    WriteRequiresApproval,
}

/// Who is calling, under whose authority, with which permissions.
#[derive(Debug, Clone)]
pub struct ToolExecutionContext {
    /// The employee the agent is acting as.
    pub actor_id: String,
    /// The employee whose request this work serves.
    pub on_behalf_of_id: String,
    /// The actor's tool allow-list, copied from the Org Directory.
    pub allowed_tools: HashSet<String>,
    pub task_id: String,
    /// Set only by the workflow engine after the assignee approved the task.
    pub approval_granted: bool,
    /// Which component is making the call (recorded in the audit trail).
    pub agent_name: String,
}

/// Tool metadata, aligned with the MCP `Tool` shape: `parameters_schema` is the tool's
/// JSON Schema (`inputSchema` in MCP).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters_schema: Value,
    pub risk_level: ToolRiskLevel,
}

#[derive(Debug, Error)]
pub enum ToolError {
    #[error("permission denied: `{actor_id}` is not allowed to use tool `{tool}`")]
    PermissionDenied { tool: String, actor_id: String },
    #[error("tool `{tool}` requires human approval before it can run")]
    ApprovalRequired { tool: String },
    #[error("unknown tool `{0}`")]
    UnknownTool(String),
    #[error("invalid arguments for tool `{tool}`: {reason}")]
    InvalidArguments { tool: String, reason: String },
    #[error("tool `{tool}` failed: {message}")]
    Execution { tool: String, message: String },
    #[error("tool provider error: {0}")]
    Provider(String),
    #[error("tool call could not be audited: {0}")]
    Audit(String),
}

/// A single enterprise capability (one CRM query, one calendar write, ...).
#[async_trait]
pub trait EnterpriseTool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    async fn invoke(&self, args: Value) -> Result<Value, ToolError>;
}

/// A backend that serves a set of tools: the in-process mock today, an MCP server
/// tomorrow. Providers know nothing about permissions; the registry owns policy.
#[async_trait]
pub trait ToolProvider: Send + Sync {
    fn provider_name(&self) -> &str;
    async fn list_tools(&self) -> Result<Vec<ToolDefinition>, ToolError>;
    async fn call_tool(&self, name: &str, args: Value) -> Result<Value, ToolError>;
}

struct RegisteredTool {
    definition: ToolDefinition,
    provider: Arc<dyn ToolProvider>,
}

/// Aggregates providers and is the single choke point for tool execution.
pub struct ToolRegistry {
    tools: HashMap<String, RegisteredTool>,
    audit: Arc<AuditLogger>,
}

impl ToolRegistry {
    pub fn new(audit: Arc<AuditLogger>) -> Self {
        Self {
            tools: HashMap::new(),
            audit,
        }
    }

    /// Discover and index a provider's tools. Tool names are global; a clash is a
    /// configuration error rather than a silent override.
    pub async fn register_provider(
        &mut self,
        provider: Arc<dyn ToolProvider>,
    ) -> Result<(), ToolError> {
        for definition in provider.list_tools().await? {
            if self.tools.contains_key(&definition.name) {
                return Err(ToolError::Provider(format!(
                    "tool `{}` from provider `{}` is already registered",
                    definition.name,
                    provider.provider_name()
                )));
            }
            self.tools.insert(
                definition.name.clone(),
                RegisteredTool {
                    definition,
                    provider: Arc::clone(&provider),
                },
            );
        }
        Ok(())
    }

    /// Every registered tool, sorted by name.
    pub fn definitions(&self) -> Vec<ToolDefinition> {
        let mut definitions: Vec<ToolDefinition> =
            self.tools.values().map(|t| t.definition.clone()).collect();
        definitions.sort_by(|a, b| a.name.cmp(&b.name));
        definitions
    }

    /// The subset of tools an actor may see, sorted by name.
    pub fn definitions_for(&self, allowed_tools: &HashSet<String>) -> Vec<ToolDefinition> {
        self.definitions()
            .into_iter()
            .filter(|d| allowed_tools.contains(&d.name))
            .collect()
    }

    pub fn definition(&self, name: &str) -> Option<&ToolDefinition> {
        self.tools.get(name).map(|t| &t.definition)
    }

    /// Structural check of `args` against the tool's JSON Schema: must be an object and
    /// carry every `required` property. (Full schema validation is the provider's job.)
    pub fn validate_arguments(definition: &ToolDefinition, args: &Value) -> Result<(), ToolError> {
        let invalid = |reason: String| ToolError::InvalidArguments {
            tool: definition.name.clone(),
            reason,
        };
        let object = args
            .as_object()
            .ok_or_else(|| invalid("arguments must be a JSON object".to_string()))?;
        let required = definition
            .parameters_schema
            .get("required")
            .and_then(Value::as_array);
        for key in required.into_iter().flatten().filter_map(Value::as_str) {
            match object.get(key) {
                Some(value) if !value.is_null() => {}
                _ => return Err(invalid(format!("missing required argument `{key}`"))),
            }
        }
        Ok(())
    }

    /// Run a tool on behalf of `ctx`, enforcing authorization, the HITL gate and audit.
    pub async fn execute(
        &self,
        ctx: &ToolExecutionContext,
        name: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        let event = |action_type: &str| {
            AuditEvent::new(
                &ctx.task_id,
                &ctx.actor_id,
                &ctx.on_behalf_of_id,
                &ctx.agent_name,
                action_type,
            )
            .tool(name)
        };

        // Invariant 1: authorization. Checked before anything else so an unauthorized
        // caller cannot even learn whether a tool exists.
        if !ctx.allowed_tools.contains(name) {
            self.audit
                .record_best_effort(
                    event(action::PERMISSION_DENIED)
                        .status(status::DENIED)
                        .detail(json!({
                            "arguments": args,
                            "reason": "tool is not in the actor's allowed_tools",
                        })),
                )
                .await;
            return Err(ToolError::PermissionDenied {
                tool: name.to_string(),
                actor_id: ctx.actor_id.clone(),
            });
        }

        let Some(registered) = self.tools.get(name) else {
            self.audit
                .record_best_effort(
                    event(action::TOOL_CALL)
                        .status(status::ERROR)
                        .detail(json!({ "arguments": args, "error": "unknown tool" })),
                )
                .await;
            return Err(ToolError::UnknownTool(name.to_string()));
        };

        // Invariant 2: no write without a human approval on record.
        if registered.definition.risk_level == ToolRiskLevel::WriteRequiresApproval
            && !ctx.approval_granted
        {
            self.audit
                .record_best_effort(
                    event(action::BLOCKED_UNAPPROVED_WRITE)
                        .status(status::BLOCKED)
                        .detail(json!({
                            "arguments": args,
                            "reason": "write tool invoked without human approval",
                        })),
                )
                .await;
            return Err(ToolError::ApprovalRequired {
                tool: name.to_string(),
            });
        }

        if let Err(error) = Self::validate_arguments(&registered.definition, &args) {
            self.audit
                .record_best_effort(
                    event(action::TOOL_CALL)
                        .status(status::ERROR)
                        .detail(json!({ "arguments": args, "error": error.to_string() })),
                )
                .await;
            return Err(error);
        }

        // Invariant 3: every permitted call and its result is audited.
        let outcome = registered.provider.call_tool(name, args.clone()).await;
        let base_detail = json!({
            "arguments": args,
            "provider": registered.provider.provider_name(),
            "risk_level": registered.definition.risk_level,
            "approval_granted": ctx.approval_granted,
        });
        match outcome {
            Ok(result) => {
                let mut detail = base_detail;
                detail["result"] = result.clone();
                self.audit
                    .record(
                        event(action::TOOL_CALL)
                            .status(status::SUCCESS)
                            .detail(detail),
                    )
                    .await
                    .map_err(|e| ToolError::Audit(e.to_string()))?;
                Ok(result)
            }
            Err(error) => {
                let mut detail = base_detail;
                detail["error"] = Value::String(error.to_string());
                self.audit
                    .record_best_effort(
                        event(action::TOOL_CALL)
                            .status(status::ERROR)
                            .detail(detail),
                    )
                    .await;
                Err(error)
            }
        }
    }
}
