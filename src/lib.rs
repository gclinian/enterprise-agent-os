//! # enterprise-agent-os
//!
//! Enterprise multi-agent MVP: a manager delegates work in natural language over LINE,
//! a Supervisor Agent routes it to the right employee's Personal Agent, the Personal
//! Agent prepares with read-only tools and drafts write actions, and nothing is written
//! until the employee approves (durable human-in-the-loop, persisted in SQLite).
//!
//! The crate is laid out as ports & adapters:
//!
//! | Port (trait)            | Adapter today                    | Swap for                     |
//! |-------------------------|----------------------------------|------------------------------|
//! | `MessagingChannel`      | `LineChannelAdapter`, simulator  | Slack, Teams                 |
//! | `TaskRepository` etc.   | `SqliteTaskRepository`           | Postgres                     |
//! | `OrgDirectory`          | `YamlOrgDirectory`               | Okta / OpenFGA               |
//! | `ToolProvider`          | `LocalMockToolProvider`          | `McpToolProvider` (`rmcp`)   |
//! | `LlmClient`             | `OpenAiCompatibleClient`         | any provider                 |
//!
//! `agents::TaskWorkflowEngine` depends only on the left column.

pub mod agents;
pub mod channels;
pub mod config;
pub mod core;
pub mod error;
pub mod llm;
pub mod tools;
pub mod web;

use std::sync::Arc;

use axum::http::{header, HeaderValue, Method};
use axum::Router;
use sqlx::SqlitePool;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::agents::TaskWorkflowEngine;
use crate::channels::{
    InMemorySimulatorChannel, LineChannelAdapter, MessagingChannel, MirroredChannel,
};
use crate::config::AppConfig;
use crate::core::audit::AuditLogger;
use crate::core::db::{SqliteAuditRepository, SqliteTaskRepository, TaskRepository};
use crate::core::org::OrgDirectory;
use crate::llm::{LlmClient, ModelRouter};
use crate::tools::{ToolProvider, ToolRegistry};
use crate::web::{AppState, ChannelMode, LlmMode, ModelNames, RuntimeMeta};

/// Everything the composition root needs that is *not* derived from config: the
/// adapters behind each port. `main` passes the real ones; tests pass fakes.
pub struct AppDependencies {
    pub config: AppConfig,
    pub pool: SqlitePool,
    pub org: Arc<dyn OrgDirectory>,
    pub llm: Arc<dyn LlmClient>,
    pub llm_mode: LlmMode,
    pub tool_providers: Vec<Arc<dyn ToolProvider>>,
}

/// Composition root: wire adapters into ports and build the shared application state.
pub async fn build_state(deps: AppDependencies) -> anyhow::Result<AppState> {
    let AppDependencies {
        config,
        pool,
        org,
        llm,
        llm_mode,
        tool_providers,
    } = deps;

    let tasks: Arc<dyn TaskRepository> = Arc::new(SqliteTaskRepository::new(pool.clone()));
    let audit = Arc::new(AuditLogger::new(Arc::new(SqliteAuditRepository::new(pool))));

    let mut registry = ToolRegistry::new(Arc::clone(&audit));
    for provider in tool_providers {
        registry.register_provider(provider).await?;
    }
    let tools = Arc::new(registry);

    // Channel: LINE when both credentials are present (mirrored into the simulator
    // feed for the dashboard), otherwise the simulator alone.
    let simulator = Arc::new(InMemorySimulatorChannel::new());
    let line = match &config.line {
        Some(line_config) => Some(Arc::new(LineChannelAdapter::new(
            line_config.channel_secret.clone(),
            line_config.channel_access_token.clone(),
        )?)),
        None => None,
    };
    let channel: Arc<dyn MessagingChannel> = match &line {
        Some(line) => Arc::new(MirroredChannel::new(
            Arc::clone(line) as Arc<dyn MessagingChannel>,
            Arc::clone(&simulator),
        )),
        None => Arc::clone(&simulator) as Arc<dyn MessagingChannel>,
    };

    let router = Arc::new(ModelRouter::new(
        llm,
        config.supervisor_model.clone(),
        config.staff_model.clone(),
        config.stt_model.clone(),
    ));
    let engine = Arc::new(TaskWorkflowEngine::new(
        Arc::clone(&tasks),
        Arc::clone(&audit),
        Arc::clone(&org),
        channel,
        router,
        Arc::clone(&tools),
    ));

    let meta = Arc::new(RuntimeMeta {
        mode: if line.is_some() {
            ChannelMode::Line
        } else {
            ChannelMode::Simulator
        },
        llm_mode,
        simulator_input_enabled: config.simulator_input_enabled(),
        models: ModelNames {
            supervisor: config.supervisor_model.clone(),
            staff: config.staff_model.clone(),
            stt: config.stt_model.clone(),
        },
        version: env!("CARGO_PKG_VERSION"),
    });

    Ok(AppState {
        engine,
        tasks,
        audit,
        org,
        tools,
        simulator,
        line,
        meta,
    })
}

/// The full HTTP application: routes plus cross-cutting middleware.
pub fn build_app(state: AppState, config: &AppConfig) -> Router {
    // Same-origin by default: the dashboard is served by this process, so no other
    // origin needs API access unless explicitly listed in CORS_ALLOWED_ORIGINS.
    let allowed_origins: Vec<HeaderValue> = config
        .cors_allowed_origins
        .iter()
        .filter_map(|origin| match HeaderValue::from_str(origin) {
            Ok(value) => Some(value),
            Err(_) => {
                tracing::warn!(%origin, "ignoring invalid CORS origin");
                None
            }
        })
        .collect();
    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(allowed_origins))
        .allow_methods([Method::GET, Method::POST])
        .allow_headers([header::CONTENT_TYPE]);

    web::router(state)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
}
