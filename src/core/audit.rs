//! Immutable audit trail service.
//!
//! Every agent handoff, tool call, permission check and human approval goes through
//! [`AuditLogger::record`]. The logger can only append — the port it writes to has no
//! update or delete, and the SQLite schema backs that up with triggers.

use std::sync::Arc;

use chrono::Utc;
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use super::db::{AuditRepository, DbError};
use super::schemas::AuditRecord;

/// Canonical `action_type` values.
pub mod action {
    pub const INSTRUCTION_RECEIVED: &str = "INSTRUCTION_RECEIVED";
    pub const INSTRUCTION_REJECTED: &str = "INSTRUCTION_REJECTED";
    pub const UNKNOWN_SENDER: &str = "UNKNOWN_SENDER";
    pub const AUDIO_TRANSCRIBED: &str = "AUDIO_TRANSCRIBED";
    pub const TASK_DISPATCHED: &str = "TASK_DISPATCHED";
    pub const DISPATCH_FAILED: &str = "DISPATCH_FAILED";
    pub const AGENT_HANDOFF: &str = "AGENT_HANDOFF";
    pub const TOOL_CALL: &str = "TOOL_CALL";
    pub const PERMISSION_DENIED: &str = "PERMISSION_DENIED";
    pub const BLOCKED_UNAPPROVED_WRITE: &str = "BLOCKED_UNAPPROVED_WRITE";
    pub const PROPOSED_ACTION_DISCARDED: &str = "PROPOSED_ACTION_DISCARDED";
    pub const PREP_COMPLETED: &str = "PREP_COMPLETED";
    pub const APPROVAL_REQUESTED: &str = "APPROVAL_REQUESTED";
    pub const HITL_APPROVED: &str = "HITL_APPROVED";
    pub const HITL_REJECTED: &str = "HITL_REJECTED";
    pub const APPROVAL_DENIED: &str = "APPROVAL_DENIED";
    pub const TASK_COMPLETED: &str = "TASK_COMPLETED";
    pub const TASK_FAILED: &str = "TASK_FAILED";
    pub const TASK_RECOVERED: &str = "TASK_RECOVERED";
    pub const REPORT_DELIVERED: &str = "REPORT_DELIVERED";
}

/// Canonical `status` values.
pub mod status {
    pub const SUCCESS: &str = "SUCCESS";
    pub const INFO: &str = "INFO";
    pub const DENIED: &str = "DENIED";
    pub const BLOCKED: &str = "BLOCKED";
    pub const ERROR: &str = "ERROR";
}

#[derive(Debug, Error)]
pub enum AuditError {
    #[error("failed to write audit record: {0}")]
    Store(#[from] DbError),
}

/// A not-yet-persisted audit entry. The logger assigns the id and timestamp.
#[derive(Debug, Clone)]
pub struct AuditEvent {
    pub task_id: String,
    pub actor_id: String,
    pub on_behalf_of_id: String,
    pub agent_name: String,
    pub action_type: String,
    pub tool_name: Option<String>,
    pub detail: Value,
    pub status: String,
}

impl AuditEvent {
    pub fn new(
        task_id: impl Into<String>,
        actor_id: impl Into<String>,
        on_behalf_of_id: impl Into<String>,
        agent_name: impl Into<String>,
        action_type: impl Into<String>,
    ) -> Self {
        Self {
            task_id: task_id.into(),
            actor_id: actor_id.into(),
            on_behalf_of_id: on_behalf_of_id.into(),
            agent_name: agent_name.into(),
            action_type: action_type.into(),
            tool_name: None,
            detail: Value::Object(serde_json::Map::new()),
            status: status::INFO.to_string(),
        }
    }

    pub fn tool(mut self, tool_name: impl Into<String>) -> Self {
        self.tool_name = Some(tool_name.into());
        self
    }

    pub fn detail(mut self, detail: Value) -> Self {
        self.detail = detail;
        self
    }

    pub fn status(mut self, status: impl Into<String>) -> Self {
        self.status = status.into();
        self
    }
}

#[derive(Clone)]
pub struct AuditLogger {
    repository: Arc<dyn AuditRepository>,
}

impl AuditLogger {
    pub fn new(repository: Arc<dyn AuditRepository>) -> Self {
        Self { repository }
    }

    /// Append one record. Callers on a security-relevant path propagate the error so an
    /// action is never performed without leaving a trace.
    pub async fn record(&self, event: AuditEvent) -> Result<AuditRecord, AuditError> {
        let record = AuditRecord {
            id: Uuid::new_v4().to_string(),
            timestamp: Utc::now(),
            task_id: event.task_id,
            actor_id: event.actor_id,
            on_behalf_of_id: event.on_behalf_of_id,
            agent_name: event.agent_name,
            action_type: event.action_type,
            tool_name: event.tool_name,
            detail_json: event.detail.to_string(),
            status: event.status,
        };
        self.repository.append(&record).await?;
        tracing::info!(
            task_id = %record.task_id,
            actor = %record.actor_id,
            on_behalf_of = %record.on_behalf_of_id,
            agent = %record.agent_name,
            action = %record.action_type,
            tool = record.tool_name.as_deref().unwrap_or("-"),
            status = %record.status,
            "audit"
        );
        Ok(record)
    }

    /// For paths that are already failing: never let an audit hiccup mask the original
    /// error, but make the gap loud in the logs.
    pub async fn record_best_effort(&self, event: AuditEvent) {
        let action_type = event.action_type.clone();
        let task_id = event.task_id.clone();
        if let Err(error) = self.record(event).await {
            tracing::error!(%task_id, %action_type, %error, "AUDIT WRITE FAILED");
        }
    }

    /// Newest first.
    pub async fn recent(&self, limit: u32) -> Result<Vec<AuditRecord>, AuditError> {
        Ok(self.repository.list_recent(limit).await?)
    }

    /// Chronological trace of a single task.
    pub async fn for_task(&self, task_id: &str) -> Result<Vec<AuditRecord>, AuditError> {
        Ok(self.repository.list_for_task(task_id).await?)
    }
}
