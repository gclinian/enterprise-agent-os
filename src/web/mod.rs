//! HTTP surface: the embedded Control Tower dashboard, the read APIs it polls, the
//! dual-phone simulator endpoints, and one webhook route shared by every channel.
//!
//! Handlers are thin and know no messaging platform by name. `POST /webhook/{channel}`
//! hands the raw request to whichever adapter is registered under that id; the adapter
//! authenticates it and returns `NormalizedEvent`s. Simulator input produces the same
//! events, so what the simulator exercises *is* the production pipeline.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::agents::TaskWorkflowEngine;
use crate::channels::{ChannelHub, ConversationFeed, FeedMessage, SimulatorChannel};
use crate::core::audit::AuditLogger;
use crate::core::db::TaskRepository;
use crate::core::messaging::ChannelError;
use crate::core::org::OrgDirectory;
use crate::core::schemas::{
    AuditRecord, ChannelAddress, ChannelId, EmployeeProfile, NormalizedEvent, TaskContract,
};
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
    /// No external channel: everything happens on the dashboard's phone mock-ups.
    Simulator,
    /// At least one real messaging channel is connected.
    Live,
}

/// One connected channel, as shown in the dashboard header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChannelInfo {
    pub id: ChannelId,
    /// Accepts inbound requests at `POST /webhook/{id}`.
    pub webhook: bool,
    /// The built-in simulator channel rather than a real platform.
    pub simulator: bool,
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
    /// Connected channels in routing-priority order.
    pub channels: Vec<ChannelInfo>,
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
    /// Every connected channel, behind one router.
    pub channels: Arc<ChannelHub>,
    /// Transcript of what was said on all channels (dashboard, tests).
    pub feed: Arc<ConversationFeed>,
    /// The simulator channel; registered with `channels` only while it is enabled.
    pub simulator: Arc<SimulatorChannel>,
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
        .route("/webhook/{channel}", post(channel_webhook))
        .with_state(state)
}

/// Accept one inbound event from any channel: note it in the transcript (so the
/// dashboard shows both sides of the chat), then run the workflow off the request
/// path. Messaging platforms expect a fast answer to their webhook, and an LLM-driven
/// prep run takes seconds; progress is observable through the polling APIs.
async fn ingest(state: &AppState, event: NormalizedEvent) {
    state.channels.record_inbound(&event).await;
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
struct FeedMessageView {
    #[serde(flatten)]
    message: FeedMessage,
    /// The employee behind (`channel`, `user_id`), when that address is bound to one.
    employee_id: Option<String>,
}

/// The conversation on every connected channel, oldest first. The dashboard's phones
/// group it by employee, so one person's chat reads the same whichever channel they
/// are actually on.
async fn simulator_messages(
    State(state): State<AppState>,
) -> Result<Json<Vec<FeedMessageView>>, AppError> {
    let mut by_address: HashMap<ChannelAddress, String> = HashMap::new();
    for employee in state.org.list_employees().await? {
        for (channel, user_id) in &employee.channel_identities {
            by_address.insert(
                ChannelAddress::new(channel, user_id.clone()),
                employee.employee_id.clone(),
            );
        }
    }
    let views = state
        .feed
        .messages()
        .await
        .into_iter()
        .map(|message| FeedMessageView {
            employee_id: by_address.get(&message.address()).cloned(),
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
    /// What the tapped button carries, e.g. `action=approve&task_id=...`.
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
/// tool and exactly why it is switched off once a real channel is connected. Returns
/// the address that employee speaks from on the simulator channel.
async fn simulator_persona(
    state: &AppState,
    employee_id: &str,
) -> Result<ChannelAddress, AppError> {
    if !state.meta.simulator_input_enabled {
        return Err(AppError::Forbidden(
            "simulator input is disabled while an external channel is connected \
             (set SIMULATOR_INPUT=on to override)"
                .to_string(),
        ));
    }
    let employee = state
        .org
        .get_employee(employee_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("unknown employee `{employee_id}`")))?;
    employee
        .address_on(&SimulatorChannel::channel_id())
        .ok_or_else(|| {
            AppError::BadRequest(format!(
                "employee `{employee_id}` has no `{}` entry under channel_identities",
                SimulatorChannel::channel_id()
            ))
        })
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

    ingest(&state, NormalizedEvent::text(persona, text)).await;
    Ok(accepted())
}

async fn simulator_postback(
    State(state): State<AppState>,
    payload: Result<Json<SimulatorPostbackRequest>, JsonRejection>,
) -> Result<impl IntoResponse, AppError> {
    let request = parse_json(payload)?;
    let persona = simulator_persona(&state, &request.employee_id).await?;
    let event = NormalizedEvent::from_decision_data(persona, &request.data)
        .map_err(|error| AppError::BadRequest(error.to_string()))?;

    ingest(&state, event).await;
    Ok(accepted())
}

// ---------------------------------------------------------------------------
// Channel webhooks
// ---------------------------------------------------------------------------

/// `POST /webhook/{channel}`: the inbound door for every messaging platform.
///
/// The route knows nothing about any of them. It looks up the adapter registered under
/// `channel` and hands it the untouched headers and raw body; authenticating the
/// request (signatures, tokens, whatever that platform uses) and parsing it are the
/// adapter's job. Requests for a channel that is not connected get `404`; requests
/// the adapter cannot authenticate get `401` and never reach the engine.
async fn channel_webhook(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    let channel = ChannelId::new(channel);
    let outcome = state
        .channels
        .receive_webhook(&channel, &headers, &body)
        .await
        .map_err(|error| {
            if matches!(error, ChannelError::Unauthorized(_)) {
                tracing::warn!(%channel, %error, "rejected a webhook that failed authentication");
            }
            AppError::from(error)
        })?;

    for event in outcome.events {
        ingest(&state, event).await;
    }
    Ok(match outcome.reply {
        Some(reply) => ([(header::CONTENT_TYPE, reply.content_type)], reply.body).into_response(),
        None => StatusCode::OK.into_response(),
    })
}
