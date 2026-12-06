//! # enterprise-agent-os
//!
//! Enterprise multi-agent MVP: a manager delegates work in natural language over a
//! messaging app (LINE first), a Supervisor Agent routes it to the right employee's
//! Personal Agent, the Personal Agent prepares with read-only tools and drafts write
//! actions, and nothing is written until the employee approves (durable
//! human-in-the-loop, persisted in SQLite).
//!
//! The crate is laid out as ports & adapters:
//!
//! | Port (trait)            | Adapter today                         | Swap for / add          |
//! |-------------------------|---------------------------------------|-------------------------|
//! | `MessageGateway`        | `ChannelHub` over `MessagingChannel`s | —                       |
//! | ↳ `MessagingChannel`    | `LineChannelAdapter`, simulator       | Slack, Teams, in-house  |
//! | `TaskRepository` etc.   | `SqliteTaskRepository`                | Postgres                |
//! | `OrgDirectory`          | `YamlOrgDirectory`                    | Okta / OpenFGA          |
//! | `ToolProvider`          | `LocalMockToolProvider`               | `McpToolProvider`       |
//! | `LlmClient`             | `OpenAiCompatibleClient`              | any provider            |
//!
//! `agents::TaskWorkflowEngine` depends only on the left column, and `core` + `agents`
//! never import `channels`: `tests/architecture.rs` fails the build if they do.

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
    ChannelHub, ChannelRegistration, ConversationFeed, LineChannelAdapter, SimulatorChannel,
};
use crate::config::AppConfig;
use crate::core::audit::AuditLogger;
use crate::core::db::{SqliteAuditRepository, SqliteTaskRepository, TaskRepository};
use crate::core::messaging::MessageGateway;
use crate::core::org::OrgDirectory;
use crate::llm::{LlmClient, ModelRouter};
use crate::tools::{ToolProvider, ToolRegistry};
use crate::web::{AppState, ChannelInfo, ChannelMode, LlmMode, ModelNames, RuntimeMeta};

/// Everything the composition root needs that is *not* derived from config: the
/// adapters behind each port. `main` passes the real ones; tests pass fakes.
pub struct AppDependencies {
    pub config: AppConfig,
    pub pool: SqlitePool,
    pub org: Arc<dyn OrgDirectory>,
    pub llm: Arc<dyn LlmClient>,
    pub llm_mode: LlmMode,
    pub tool_providers: Vec<Arc<dyn ToolProvider>>,
    /// External messaging channels, in routing-priority order. Empty = Simulator Mode.
    /// The simulator channel is added by [`build_state`] and must not be listed here.
    pub channels: Vec<ChannelRegistration>,
}

/// Start an adapter for every external channel that has credentials in `config`.
///
/// **This function is the only place that maps configuration to channel adapters.**
/// Supporting another platform is: write its adapter under `channels/`, read its
/// credentials in `AppConfig`, and add one `if let` here. The agents, the workflow
/// engine, the HTTP routes and the dashboard pick it up without changes.
pub fn configured_channels(config: &AppConfig) -> anyhow::Result<Vec<ChannelRegistration>> {
    let mut channels = Vec::new();
    if let Some(line) = &config.line {
        let adapter = LineChannelAdapter::new(
            line.channel_secret.clone(),
            line.channel_access_token.clone(),
        )?;
        channels.push(ChannelRegistration::with_webhook(Arc::new(adapter)));
    }
    Ok(channels)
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
        channels,
    } = deps;

    let tasks: Arc<dyn TaskRepository> = Arc::new(SqliteTaskRepository::new(pool.clone()));
    let audit = Arc::new(AuditLogger::new(Arc::new(SqliteAuditRepository::new(pool))));

    let mut registry = ToolRegistry::new(Arc::clone(&audit));
    for provider in tool_providers {
        registry.register_provider(provider).await?;
    }
    let tools = Arc::new(registry);

    // Messaging: one hub over every registered channel. External channels come
    // first, so they win when someone is bound on several and none is preferred.
    let feed = Arc::new(ConversationFeed::new());
    let simulator = Arc::new(SimulatorChannel::new());
    let mut hub = ChannelHub::new(Arc::clone(&feed));
    let external_channel_connected = !channels.is_empty();
    for registration in channels {
        hub.register(registration)?;
    }
    // The simulator is a real channel while it is enabled (people are reachable on
    // their simulator identity and the dashboard can speak as them). Once a real
    // channel is connected it is switched off unless explicitly forced on; the
    // dashboard then only mirrors the live conversation.
    let simulator_input_enabled = config.simulator_input.resolve(external_channel_connected);
    if simulator_input_enabled {
        hub.register(ChannelRegistration::outbound_only(
            Arc::clone(&simulator) as Arc<dyn channels::MessagingChannel>
        ))?;
    }
    let hub = Arc::new(hub);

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
        Arc::clone(&hub) as Arc<dyn MessageGateway>,
        router,
        Arc::clone(&tools),
    ));

    let meta = Arc::new(RuntimeMeta {
        mode: if external_channel_connected {
            ChannelMode::Live
        } else {
            ChannelMode::Simulator
        },
        channels: hub
            .channel_ids()
            .into_iter()
            .map(|id| ChannelInfo {
                webhook: hub.has_webhook(&id),
                simulator: id == SimulatorChannel::channel_id(),
                id,
            })
            .collect(),
        llm_mode,
        simulator_input_enabled,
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
        channels: hub,
        feed,
        simulator,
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
