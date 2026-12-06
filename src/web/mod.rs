//! HTTP surface: the embedded Control Tower dashboard, the read APIs it polls, the
//! dual-phone simulator endpoints, and the LINE webhook.
//!
//! Handlers are thin. Simulator input and LINE webhooks are both reduced to a
//! `NormalizedEvent` and handed to the same `TaskWorkflowEngine`, so what the simulator
//! exercises *is* the production pipeline.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Redirect};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::agents::TaskWorkflowEngine;
use crate::channels::line::SIGNATURE_HEADER;
use crate::channels::{InMemorySimulatorChannel, LineChannelAdapter, SimulatorMessage};
use crate::core::audit::AuditLogger;
use crate::core::db::TaskRepository;
use crate::core::org::OrgDirectory;
use crate::core::schemas::{AuditRecord, EmployeeProfile, NormalizedEvent, TaskContract};
use crate::error::AppError;
use crate::tools::{ToolDefinition, ToolRegistry};

/// The whole dashboard: one HTML file, compiled into the binary. No build step.
pub const DASHBOARD_HTML: &str = include_str!("dashboard.html");

const DEFAULT_TASK_LIMIT: u32 = 100;
const DEFAULT_AUDIT_LIMIT: u32 = 200;
const MAX_LIST_LIMIT: u32 = 1000;
const MAX_SIMULATOR_TEXT_CHARS: usize = 2000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelMode {
    Simulator,
    Line,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum LlmMode {
    #[serde(rename = "live")]
    Live,
    #[serde(rename = "offline-demo")]
    OfflineDemo,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelNames {
    pub supervisor: String,
    pub staff: String,
    pub stt: String,
}

/// Static facts about this process, shown in the dashboard header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeMeta {
    pub mode: ChannelMode,
    pub llm_mode: LlmMode,
    pub simulator_input_enabled: bool,
    pub models: ModelNames,
    pub version: &'static str,
}

#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<TaskWorkflowEngine>,
    pub tasks: Arc<dyn TaskRepository>,
    pub audit: Arc<AuditLogger>,
    pub org: Arc<dyn OrgDirectory>,
    pub tools: Arc<ToolRegistry>,
    pub simulator: Arc<InMemorySimulatorChannel>,
    pub line: Option<Arc<LineChannelAdapter>>,
    pub meta: Arc<RuntimeMeta>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(|| async { Redirect::to("/dashboard") }))
        .route("/dashboard", get(dashboard))
        .route("/healthz", get(healthz))
        .route("/api/meta", get(meta))
        .route("/api/org", get(org))
        .route("/api/tools", get(tools))
        .route("/api/tasks", get(tasks))
        .route("/api/audit-logs", get(audit_logs))
        .route("/api/simulator/messages", get(simulator_messages))
        .route("/api/simulator/text", post(simulator_text))
        .route("/api/simulator/postback", post(simulator_postback))
        .route("/webhook/line", post(line_webhook))
        .with_state(state)
}

/// Run the workflow off the request path. LINE expects a fast 200, and an LLM-driven
/// prep run takes seconds; progress is observable through the polling APIs.
fn spawn_event(state: &AppState, event: NormalizedEvent) {
    let engine = Arc::clone(&state.engine);
    tokio::spawn(async move {
        match engine.handle_incoming_event(event).await {
            Ok(outcome) => tracing::info!(?outcome, "event handled"),
            // Business refusals (unknown sender, not the assignee, ...) land here too;
            // the engine has already told the user and written the audit record.
            Err(error) => tracing::warn!(%error, "event was not processed"),
        }
    });
}

// ---------------------------------------------------------------------------
// Dashboard + read APIs
// ---------------------------------------------------------------------------

async fn dashboard() -> impl IntoResponse {
    ([(header::CACHE_CONTROL, "no-store")], Html(DASHBOARD_HTML))
}

async fn healthz() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

async fn meta(State(state): State<AppState>) -> Json<RuntimeMeta> {
    Json(state.meta.as_ref().clone())
}

async fn org(State(state): State<AppState>) -> Result<Json<Vec<EmployeeProfile>>, AppError> {
    Ok(Json(state.org.list_employees().await?))
}

async fn tools(State(state): State<AppState>) -> Json<Vec<ToolDefinition>> {
    Json(state.tools.definitions())
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    limit: Option<u32>,
    task_id: Option<String>,
}

fn clamp_limit(requested: Option<u32>, default: u32) -> u32 {
    requested.unwrap_or(default).clamp(1, MAX_LIST_LIMIT)
}

async fn tasks(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<TaskContract>>, AppError> {
    let limit = clamp_limit(query.limit, DEFAULT_TASK_LIMIT);
    Ok(Json(state.tasks.list_recent(limit).await?))
}

/// Newest first, optionally narrowed to one task.
async fn audit_logs(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<AuditRecord>>, AppError> {
    let limit = clamp_limit(query.limit, DEFAULT_AUDIT_LIMIT);
    let records = match query.task_id.as_deref().filter(|id| !id.is_empty()) {
        Some(task_id) => {
            let mut records = state.audit.for_task(task_id).await?;
            records.reverse();
            records.truncate(limit as usize);
            records
        }
        None => state.audit.recent(limit).await?,
    };
    Ok(Json(records))
}

// ---------------------------------------------------------------------------
// Dual-phone simulator
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize)]
struct SimulatorMessageView {
    #[serde(flatten)]
    message: SimulatorMessage,
    /// The employee behind `user_id`, when the channel id is bound to one.
    employee_id: Option<String>,
}

async fn simulator_messages(
    State(state): State<AppState>,
) -> Result<Json<Vec<SimulatorMessageView>>, AppError> {
    let by_channel_id: HashMap<String, String> = state
        .org
        .list_employees()
        .await?
        .into_iter()
        .map(|employee| (employee.line_user_id, employee.employee_id))
        .collect();
    let views = state
        .simulator
        .messages()
        .await
        .into_iter()
        .map(|message| SimulatorMessageView {
            employee_id: by_channel_id.get(&message.user_id).cloned(),
            message,
        })
        .collect();
    Ok(Json(views))
}

#[derive(Debug, Deserialize)]
struct SimulatorTextRequest {
    employee_id: String,
    text: String,
}

#[derive(Debug, Deserialize)]
struct SimulatorPostbackRequest {
    employee_id: String,
    /// Exactly what a LINE postback button carries, e.g. `action=approve&task_id=...`.
    data: String,
}

fn accepted() -> (StatusCode, Json<Value>) {
    (StatusCode::ACCEPTED, Json(json!({ "accepted": true })))
}

fn parse_json<T>(payload: Result<Json<T>, JsonRejection>) -> Result<T, AppError> {
    payload
        .map(|Json(body)| body)
        .map_err(|rejection| AppError::BadRequest(rejection.body_text()))
}

/// The simulator lets the caller act as any employee, which is the point of a demo
/// tool and exactly why it is switched off when real LINE credentials are configured.
async fn simulator_persona(
    state: &AppState,
    employee_id: &str,
) -> Result<EmployeeProfile, AppError> {
    if !state.meta.simulator_input_enabled {
        return Err(AppError::Forbidden(
            "simulator input is disabled while LINE is configured (set SIMULATOR_INPUT=on to override)"
                .to_string(),
        ));
    }
    state
        .org
        .get_employee(employee_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("unknown employee `{employee_id}`")))
}

async fn simulator_text(
    State(state): State<AppState>,
    payload: Result<Json<SimulatorTextRequest>, JsonRejection>,
) -> Result<impl IntoResponse, AppError> {
    let request = parse_json(payload)?;
    let persona = simulator_persona(&state, &request.employee_id).await?;
    let text = request.text.trim();
    if text.is_empty() {
        return Err(AppError::BadRequest("text must not be empty".to_string()));
    }
    if text.chars().count() > MAX_SIMULATOR_TEXT_CHARS {
        return Err(AppError::BadRequest(format!(
            "text must be at most {MAX_SIMULATOR_TEXT_CHARS} characters"
        )));
    }

    let event = NormalizedEvent::text(persona.line_user_id, text);
    state.simulator.record_inbound(&event).await;
    spawn_event(&state, event);
    Ok(accepted())
}

async fn simulator_postback(
    State(state): State<AppState>,
    payload: Result<Json<SimulatorPostbackRequest>, JsonRejection>,
) -> Result<impl IntoResponse, AppError> {
    let request = parse_json(payload)?;
    let persona = simulator_persona(&state, &request.employee_id).await?;
    let event = NormalizedEvent::from_postback_data(persona.line_user_id, &request.data)
        .map_err(|error| AppError::BadRequest(error.to_string()))?;

    state.simulator.record_inbound(&event).await;
    spawn_event(&state, event);
    Ok(accepted())
}

// ---------------------------------------------------------------------------
// LINE webhook
// ---------------------------------------------------------------------------

/// `POST /webhook/line`. The signature is verified against the raw body bytes before
/// anything is parsed; unsigned or tampered requests never reach the engine.
async fn line_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, AppError> {
    let line = state.line.as_ref().ok_or_else(|| {
        AppError::ServiceUnavailable(
            "LINE is not configured; running in Simulator Mode".to_string(),
        )
    })?;

    let signature = headers
        .get(SIGNATURE_HEADER)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("missing X-Line-Signature header".to_string()))?;
    if !line.verify_signature(&body, signature) {
        tracing::warn!("rejected LINE webhook with an invalid signature");
        return Err(AppError::Unauthorized(
            "invalid X-Line-Signature".to_string(),
        ));
    }

    for event in line.parse_webhook(&body)? {
        // Mirror what the human said so the dashboard shows both sides of the chat.
        state.simulator.record_inbound(&event).await;
        spawn_event(&state, event);
    }
    Ok(StatusCode::OK)
}
