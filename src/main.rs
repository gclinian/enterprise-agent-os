//! Entrypoint: load config, pick adapters, assemble the Axum app, serve until signalled.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use enterprise_agent_os::config::AppConfig;
use enterprise_agent_os::core::db;
use enterprise_agent_os::core::org::{OrgDirectory, YamlOrgDirectory, DEFAULT_ORG_DIRECTORY_YAML};
use enterprise_agent_os::llm::{
    LlmClient, OfflineDemoLlmClient, OpenAiClientConfig, OpenAiCompatibleClient,
};
use enterprise_agent_os::tools::mock_enterprise::LocalMockToolProvider;
use enterprise_agent_os::tools::ToolProvider;
use enterprise_agent_os::web::{AppState, LlmMode};
use enterprise_agent_os::{build_app, build_state, configured_channels, AppDependencies};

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

    // Messaging channels. One adapter per platform that has credentials in the
    // environment; none at all means Simulator Mode. Agents and workflows are the
    // same either way (see `configured_channels` for how to add a platform).
    let channels = configured_channels(&config).context("could not start a channel adapter")?;

    let state = build_state(AppDependencies {
        config: config.clone(),
        pool,
        org,
        llm,
        llm_mode,
        tool_providers,
        channels,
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

    log_startup_summary(&config, &state, llm_mode);
    warn_about_unreachable_employees(&state).await?;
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

/// An employee who is not bound on any connected channel cannot be sent an approval
/// card. Say so at startup instead of letting a task sit in `AwaitingApproval` with
/// nobody able to press the button.
async fn warn_about_unreachable_employees(state: &AppState) -> anyhow::Result<()> {
    let connected = state.channels.channel_ids();
    let unreachable: Vec<String> = state
        .org
        .list_employees()
        .await
        .context("could not read org directory")?
        .into_iter()
        .filter(|employee| {
            !connected
                .iter()
                .any(|channel| employee.identity_on(channel).is_some())
        })
        .map(|employee| format!("{} ({})", employee.name, employee.employee_id))
        .collect();
    if !unreachable.is_empty() {
        let connected: Vec<&str> = connected.iter().map(|channel| channel.as_str()).collect();
        tracing::warn!(
            employees = %unreachable.join(", "),
            connected_channels = %connected.join(", "),
            "these employees have no identity on any connected channel, so messages to them \
             cannot be delivered. Have each person message the bot, copy the user id it \
             replies with into their `channel_identities` in the org directory (for the demo \
             roster: BOSS_LINE_USER_ID / STAFF_MING_LINE_USER_ID / ... in .env), and restart."
        );
    }
    Ok(())
}

fn log_startup_summary(config: &AppConfig, state: &AppState, llm_mode: LlmMode) {
    let external: Vec<_> = state
        .meta
        .channels
        .iter()
        .filter(|channel| !channel.simulator)
        .collect();
    if external.is_empty() {
        tracing::info!("channels: Simulator Mode (no external messaging channel is configured)");
    }
    for channel in external {
        if channel.webhook {
            tracing::info!(
                "channel `{id}` is live. Point its webhook at https://<public-host>/webhook/{id}",
                id = channel.id
            );
        } else {
            tracing::info!("channel `{}` is live (outbound only)", channel.id);
        }
    }
    tracing::info!(
        llm = ?llm_mode,
        base_url = %config.llm_base_url,
        supervisor_model = %config.supervisor_model,
        staff_model = %config.staff_model,
        stt_model = %config.stt_model,
        "model routing"
    );
    let live = state.meta.channels.iter().any(|channel| !channel.simulator);
    if state.meta.simulator_input_enabled {
        if live {
            tracing::warn!(
                "SIMULATOR_INPUT is forced on while a real channel is live: anyone who can \
                 reach this server can act as any employee through /api/simulator/*"
            );
        }
    } else {
        tracing::info!(
            "the simulator channel is off (a real channel is connected); the dashboard only \
             mirrors the live conversation"
        );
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
