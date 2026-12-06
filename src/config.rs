//! Typed application configuration, loaded once from the environment (`.env` is read
//! by `main` via `dotenvy` before this runs).

use std::net::{IpAddr, SocketAddr};

use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("environment variable `{key}` has an invalid value `{value}`: {reason}")]
    Invalid {
        key: &'static str,
        value: String,
        reason: String,
    },
}

/// Whether the simulator channel is live: the dashboard may *inject* events (send text
/// / tap buttons as any employee) and people can be reached on their simulator
/// identity. Those endpoints are unauthenticated impersonation by design, so the
/// simulator is on for local Simulator Mode and off as soon as a real channel is
/// connected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SimulatorInput {
    /// Enabled when no external channel is connected, disabled otherwise.
    Auto,
    On,
    Off,
}

impl SimulatorInput {
    /// `external_channel_connected`: at least one real messaging channel is live.
    pub fn resolve(self, external_channel_connected: bool) -> bool {
        match self {
            SimulatorInput::On => true,
            SimulatorInput::Off => false,
            SimulatorInput::Auto => !external_channel_connected,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineConfig {
    pub channel_secret: String,
    pub channel_access_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppConfig {
    pub host: IpAddr,
    pub port: u16,
    pub database_url: String,
    pub org_directory_path: String,

    pub llm_base_url: String,
    /// Empty means "no real model": the offline demo LLM is used instead.
    pub llm_api_key: String,
    pub supervisor_model: String,
    pub staff_model: String,
    pub stt_model: String,
    pub stt_base_url: Option<String>,
    pub stt_api_key: Option<String>,

    /// Credentials of each external channel adapter this build knows how to start.
    /// `None` when either LINE credential is missing. With no external channel at
    /// all the app boots in Simulator Mode.
    pub line: Option<LineConfig>,
    pub simulator_input: SimulatorInput,
    /// Extra origins allowed to call the API cross-origin. Empty = same-origin only.
    pub cors_allowed_origins: Vec<String>,
}

pub const DEFAULT_HOST: &str = "127.0.0.1";
pub const DEFAULT_PORT: u16 = 3000;
pub const DEFAULT_DATABASE_URL: &str = "sqlite://data/enterprise_agent_os.db";
pub const DEFAULT_ORG_DIRECTORY_PATH: &str = "config/org_directory.yaml";
pub const DEFAULT_LLM_BASE_URL: &str = "https://api.openai.com/v1";
pub const DEFAULT_SUPERVISOR_MODEL: &str = "gpt-4o";
pub const DEFAULT_STAFF_MODEL: &str = "gpt-4o-mini";
pub const DEFAULT_STT_MODEL: &str = "whisper-1";

impl AppConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Build from any key/value source (the process env in production, a closure in
    /// tests). Blank values are treated as unset.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let get = |key: &str| {
            lookup(key)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let get_or = |key: &str, default: &str| get(key).unwrap_or_else(|| default.to_string());

        let host_raw = get_or("HOST", DEFAULT_HOST);
        let host = host_raw
            .parse::<IpAddr>()
            .map_err(|e| ConfigError::Invalid {
                key: "HOST",
                value: host_raw.clone(),
                reason: e.to_string(),
            })?;
        let port = match get("PORT") {
            None => DEFAULT_PORT,
            Some(raw) => raw.parse::<u16>().map_err(|e| ConfigError::Invalid {
                key: "PORT",
                value: raw.clone(),
                reason: e.to_string(),
            })?,
        };

        let simulator_input = match get("SIMULATOR_INPUT")
            .map(|v| v.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("auto") => SimulatorInput::Auto,
            Some("on") | Some("true") | Some("1") => SimulatorInput::On,
            Some("off") | Some("false") | Some("0") => SimulatorInput::Off,
            Some(other) => {
                return Err(ConfigError::Invalid {
                    key: "SIMULATOR_INPUT",
                    value: other.to_string(),
                    reason: "expected auto, on or off".to_string(),
                })
            }
        };

        // Both credentials are required for LINE; anything less is Simulator Mode.
        let line = match (get("LINE_CHANNEL_SECRET"), get("LINE_CHANNEL_ACCESS_TOKEN")) {
            (Some(channel_secret), Some(channel_access_token)) => Some(LineConfig {
                channel_secret,
                channel_access_token,
            }),
            _ => None,
        };

        Ok(Self {
            host,
            port,
            database_url: get_or("DATABASE_URL", DEFAULT_DATABASE_URL),
            org_directory_path: get_or("ORG_DIRECTORY_PATH", DEFAULT_ORG_DIRECTORY_PATH),
            llm_base_url: get_or("LLM_BASE_URL", DEFAULT_LLM_BASE_URL),
            llm_api_key: get("LLM_API_KEY").unwrap_or_default(),
            supervisor_model: get_or("SUPERVISOR_MODEL", DEFAULT_SUPERVISOR_MODEL),
            staff_model: get_or("STAFF_MODEL", DEFAULT_STAFF_MODEL),
            stt_model: get_or("STT_MODEL", DEFAULT_STT_MODEL),
            stt_base_url: get("STT_BASE_URL"),
            stt_api_key: get("STT_API_KEY"),
            line,
            simulator_input,
            cors_allowed_origins: get("CORS_ALLOWED_ORIGINS")
                .map(|raw| {
                    raw.split(',')
                        .map(|origin| origin.trim().trim_end_matches('/').to_string())
                        .filter(|origin| !origin.is_empty())
                        .collect()
                })
                .unwrap_or_default(),
        })
    }

    pub fn bind_addr(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.port)
    }

    pub fn line_enabled(&self) -> bool {
        self.line.is_some()
    }

    pub fn llm_configured(&self) -> bool {
        !self.llm_api_key.is_empty()
    }

    /// What the configuration alone implies. The running app decides from the
    /// channels actually registered (see `build_state`), which is the same answer
    /// unless adapters were injected directly.
    pub fn simulator_input_enabled(&self) -> bool {
        self.simulator_input.resolve(self.line_enabled())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn config(pairs: &[(&str, &str)]) -> Result<AppConfig, ConfigError> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        AppConfig::from_lookup(|key| map.get(key).cloned())
    }

    #[test]
    fn empty_environment_boots_in_simulator_mode() {
        let config = config(&[]).expect("defaults are valid");
        assert_eq!(config.bind_addr().to_string(), "127.0.0.1:3000");
        assert!(!config.line_enabled());
        assert!(!config.llm_configured());
        assert!(config.simulator_input_enabled());
        assert_eq!(config.database_url, DEFAULT_DATABASE_URL);
        assert!(config.cors_allowed_origins.is_empty());
    }

    #[test]
    fn line_needs_both_credentials_and_blank_counts_as_unset() {
        let half = config(&[
            ("LINE_CHANNEL_SECRET", "s"),
            ("LINE_CHANNEL_ACCESS_TOKEN", "  "),
        ])
        .expect("valid");
        assert!(!half.line_enabled());

        let full = config(&[
            ("LINE_CHANNEL_SECRET", "s"),
            ("LINE_CHANNEL_ACCESS_TOKEN", "t"),
        ])
        .expect("valid");
        assert!(full.line_enabled());
        // Impersonation endpoints close automatically once real LINE is wired up...
        assert!(!full.simulator_input_enabled());
        // ...unless explicitly forced on for a rehearsal.
        let forced = config(&[
            ("LINE_CHANNEL_SECRET", "s"),
            ("LINE_CHANNEL_ACCESS_TOKEN", "t"),
            ("SIMULATOR_INPUT", "ON"),
        ])
        .expect("valid");
        assert!(forced.simulator_input_enabled());
    }

    #[test]
    fn invalid_values_are_reported_with_their_key() {
        assert!(matches!(
            config(&[("PORT", "eighty")]),
            Err(ConfigError::Invalid { key: "PORT", .. })
        ));
        assert!(matches!(
            config(&[("HOST", "not-an-ip")]),
            Err(ConfigError::Invalid { key: "HOST", .. })
        ));
        assert!(matches!(
            config(&[("SIMULATOR_INPUT", "maybe")]),
            Err(ConfigError::Invalid {
                key: "SIMULATOR_INPUT",
                ..
            })
        ));
    }

    #[test]
    fn overrides_are_applied() {
        let config = config(&[
            ("HOST", "0.0.0.0"),
            ("PORT", "8080"),
            ("LLM_API_KEY", "sk-test"),
            ("SUPERVISOR_MODEL", "big"),
            ("STAFF_MODEL", "small"),
            (
                "CORS_ALLOWED_ORIGINS",
                "https://a.example/, https://b.example",
            ),
        ])
        .expect("valid");
        assert_eq!(config.bind_addr().to_string(), "0.0.0.0:8080");
        assert!(config.llm_configured());
        assert_eq!(
            (
                config.supervisor_model.as_str(),
                config.staff_model.as_str()
            ),
            ("big", "small")
        );
        assert_eq!(
            config.cors_allowed_origins,
            vec!["https://a.example", "https://b.example"]
        );
    }
}
