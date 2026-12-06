//! Entrypoint: load config, pick adapters, assemble the Axum app, serve until signalled.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use enterprise_agent_os::channels::base::is_simulator_user;
use enterprise_agent_os::config::AppConfig;
use enterprise_agent_os::core::db;
use enterprise_agent_os::core::org::{OrgDirectory, YamlOrgDirectory, DEFAULT_ORG_DIRECTORY_YAML};
use enterprise_agent_os::llm::{
    LlmClient, OfflineDemoLlmClient, OpenAiClientConfig, OpenAiCompatibleClient,
};
use enterprise_agent_os::tools::mock_enterprise::LocalMockToolProvider;
use enterprise_agent_os::tools::ToolProvider;
use enterprise_agent_os::web::{AppState, LlmMode};
use enterprise_agent_os::{build_app, build_state, AppDependencies};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // `.env` is optional: with no file and no variables the app boots in Simulator Mode.
    let dotenv = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn")),
        )
        .init();
    if let Ok(path) = &dotenv {
        tracing::info!(path = %path.display(), "loaded environment file");
    }

    let config = AppConfig::from_env().context("invalid configuration")?;
    let pool = db::connect(&config.database_url)
        .await
        .with_context(|| format!("could not open database `{}`", config.database_url))?;
    let org = load_org_directory(&config)?;
    let (llm, llm_mode) = build_llm_client(&config)?;

    // Tool backends. To attach real systems, register `McpToolProvider`s here; agents
    // and workflows do not change (see src/tools/mcp_bridge.rs).
    let tool_providers: Vec<Arc<dyn ToolProvider>> = vec![Arc::new(LocalMockToolProvider::new())];

    let state = build_state(AppDependencies {
        config: config.clone(),
        pool,
        org,
        llm,
        llm_mode,
        tool_providers,
    })
    .await
    .context("could not assemble application")?;

    let recovered = state
        .engine
        .recover_interrupted_tasks()
        .await
        .context("could not recover interrupted tasks")?;
    if recovered > 0 {
        tracing::warn!(
            recovered,
            "closed tasks that were interrupted by the previous shutdown"
        );
    }

    log_startup_summary(&config, llm_mode);
    warn_about_unbound_line_users(&config, &state).await?;
    let app = build_app(state, &config);
    let listener = TcpListener::bind(config.bind_addr())
        .await
        .with_context(|| format!("could not bind {}", config.bind_addr()))?;
    tracing::info!(
        "Control Tower dashboard: http://{}/dashboard",
        config.bind_addr()
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("server error")?;
    tracing::info!("shut down cleanly");
    Ok(())
}

fn load_org_directory(config: &AppConfig) -> anyhow::Result<Arc<dyn OrgDirectory>> {
    let path = Path::new(&config.org_directory_path);
    let directory = if path.exists() {
        YamlOrgDirectory::from_path(path)
            .with_context(|| format!("invalid org directory `{}`", path.display()))?
    } else {
        tracing::warn!(
            path = %path.display(),
            "org directory file not found, using the roster embedded in the binary"
        );
        YamlOrgDirectory::from_yaml_str(DEFAULT_ORG_DIRECTORY_YAML)
            .context("embedded org directory is invalid")?
    };
    Ok(Arc::new(directory))
}

fn build_llm_client(config: &AppConfig) -> anyhow::Result<(Arc<dyn LlmClient>, LlmMode)> {
    if !config.llm_configured() {
        tracing::warn!(
            "LLM_API_KEY is not set: using the scripted OFFLINE DEMO LLM. \
             Responses are rule-based and voice messages cannot be transcribed."
        );
        return Ok((Arc::new(OfflineDemoLlmClient::new()), LlmMode::OfflineDemo));
    }
    let client = OpenAiCompatibleClient::new(OpenAiClientConfig {
        base_url: config.llm_base_url.clone(),
        api_key: config.llm_api_key.clone(),
        stt_model: config.stt_model.clone(),
        stt_base_url: config.stt_base_url.clone(),
        stt_api_key: config.stt_api_key.clone(),
        timeout: Duration::from_secs(90),
    })
    .context("could not build LLM client")?;
    Ok((Arc::new(client), LlmMode::Live))
}

/// With LINE live, an employee who still has a `sim_*` channel id cannot be reached on
/// a phone: their cards only show up on the dashboard. Say so at startup instead of
/// letting a task sit in `AwaitingApproval` with nobody able to tap the button.
async fn warn_about_unbound_line_users(config: &AppConfig, state: &AppState) -> anyhow::Result<()> {
    if !config.line_enabled() {
        return Ok(());
    }
    let unbound: Vec<String> = state
        .org
        .list_employees()
        .await
        .context("could not read org directory")?
        .into_iter()
        .filter(|employee| is_simulator_user(&employee.line_user_id))
        .map(|employee| format!("{} ({})", employee.name, employee.employee_id))
        .collect();
    if !unbound.is_empty() {
        tracing::warn!(
            employees = %unbound.join(", "),
            "LINE is live but these employees have no real LINE userId yet. Messages to them \
             appear only on the dashboard. Have each person message the bot, copy the logged \
             user_id into .env (BOSS_LINE_USER_ID / STAFF_MING_LINE_USER_ID / ...), and restart."
        );
    }
    Ok(())
}

fn log_startup_summary(config: &AppConfig, llm_mode: LlmMode) {
    if config.line_enabled() {
        tracing::info!(
            "channel: LINE Live. Point the LINE webhook at https://<public-host>/webhook/line"
        );
    } else {
        tracing::info!(
            "channel: Simulator Mode (LINE_CHANNEL_SECRET / LINE_CHANNEL_ACCESS_TOKEN not set)"
        );
    }
    tracing::info!(
        llm = ?llm_mode,
        base_url = %config.llm_base_url,
        supervisor_model = %config.supervisor_model,
        staff_model = %config.staff_model,
        stt_model = %config.stt_model,
        "model routing"
    );
    if config.simulator_input_enabled() {
        if config.line_enabled() {
            tracing::warn!(
                "SIMULATOR_INPUT is forced on while LINE is live: anyone who can reach this \
                 server can act as any employee through /api/simulator/*"
            );
        }
    } else {
        tracing::info!("simulator input endpoints are disabled (LINE is configured)");
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "could not listen for Ctrl+C");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::error!(%error, "could not listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received, draining connections");
}
