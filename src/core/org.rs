//! Identity & org structure port (`OrgDirectory`) and its YAML adapter.
//!
//! Agents ask this port three questions: "who is behind this channel address?", "who
//! did the boss mean by 小明?", and "may A delegate to B?". Swapping the YAML file for
//! Okta/OpenFGA is a new adapter behind the same trait.
//!
//! The directory is also where a person's identities on the various messaging channels
//! are bound to one employee record, which is what lets the same person be reached (and
//! recognised) on whichever channel is connected.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use async_trait::async_trait;
use serde::Deserialize;
use thiserror::Error;

use super::schemas::{ChannelAddress, ChannelId, EmployeeProfile};

/// The roster compiled into the binary, used when no directory file is found on disk.
pub const DEFAULT_ORG_DIRECTORY_YAML: &str = include_str!("../../config/org_directory.yaml");

#[derive(Debug, Error)]
pub enum OrgError {
    #[error("could not read org directory `{path}`: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("org directory is not valid YAML: {0}")]
    Parse(#[from] serde_yaml::Error),
    #[error("org directory is invalid: {0}")]
    Invalid(String),
    #[error("org directory backend error: {0}")]
    Backend(String),
}

#[async_trait]
pub trait OrgDirectory: Send + Sync {
    async fn list_employees(&self) -> Result<Vec<EmployeeProfile>, OrgError>;

    async fn get_employee(&self, employee_id: &str) -> Result<Option<EmployeeProfile>, OrgError>;

    /// Map a channel address (a user id on one specific channel) to an employee. The
    /// same user id on a different channel is a different address.
    async fn find_by_channel_address(
        &self,
        address: &ChannelAddress,
    ) -> Result<Option<EmployeeProfile>, OrgError>;

    /// Resolve a name or alias as a human would say it ("小明", "王小明", "ming").
    /// Returns `None` when nothing matches *or* when the name is ambiguous.
    async fn resolve_by_name(
        &self,
        name_or_alias: &str,
    ) -> Result<Option<EmployeeProfile>, OrgError>;

    /// Every employee whose name or alias appears verbatim inside `text`.
    async fn find_mentioned(&self, text: &str) -> Result<Vec<EmployeeProfile>, OrgError>;

    /// True when `manager_id` sits somewhere above `employee_id` in the reporting line.
    async fn is_in_reporting_chain(
        &self,
        manager_id: &str,
        employee_id: &str,
    ) -> Result<bool, OrgError> {
        let mut seen = HashSet::new();
        let mut cursor = self
            .get_employee(employee_id)
            .await?
            .and_then(|e| e.manager_id);
        while let Some(current) = cursor {
            if current == manager_id {
                return Ok(true);
            }
            if !seen.insert(current.clone()) {
                return Ok(false); // cycle guard for malformed directories
            }
            cursor = self
                .get_employee(&current)
                .await?
                .and_then(|e| e.manager_id);
        }
        Ok(false)
    }
}

#[derive(Debug, Deserialize)]
struct OrgFile {
    employees: Vec<EmployeeProfile>,
}

#[derive(Debug, Clone)]
pub struct YamlOrgDirectory {
    employees: Vec<EmployeeProfile>,
}

impl YamlOrgDirectory {
    /// Load from disk, resolving `${VAR:-default}` placeholders from the process env.
    pub fn from_path(path: impl AsRef<Path>) -> Result<Self, OrgError> {
        let path = path.as_ref();
        let yaml = std::fs::read_to_string(path).map_err(|source| OrgError::Io {
            path: path.display().to_string(),
            source,
        })?;
        Self::from_yaml_str(&yaml)
    }

    pub fn from_yaml_str(yaml: &str) -> Result<Self, OrgError> {
        Self::from_yaml_str_with_env(yaml, |key| std::env::var(key).ok())
    }

    /// Same as [`from_yaml_str`](Self::from_yaml_str) with an injectable env lookup, so
    /// tests stay hermetic regardless of the developer's shell.
    pub fn from_yaml_str_with_env(
        yaml: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, OrgError> {
        let mut file: OrgFile = serde_yaml::from_str(yaml)?;
        for employee in &mut file.employees {
            // `${VAR:-}` resolving to nothing means "not bound on this channel yet":
            // the entry is dropped rather than kept as an empty id.
            let mut bound = BTreeMap::new();
            for (channel, template) in &employee.channel_identities {
                let user_id = expand_placeholders(template, &env)?;
                let user_id = user_id.trim();
                if !user_id.is_empty() {
                    bound.insert(channel.clone(), user_id.to_string());
                }
            }
            employee.channel_identities = bound;
        }
        Self::from_employees(file.employees)
    }

    pub fn from_employees(employees: Vec<EmployeeProfile>) -> Result<Self, OrgError> {
        let mut ids = HashSet::new();
        let mut addresses: HashSet<(&ChannelId, &str)> = HashSet::new();
        for employee in &employees {
            if employee.employee_id.trim().is_empty() {
                return Err(OrgError::Invalid("employee_id must not be empty".into()));
            }
            if !ids.insert(employee.employee_id.as_str()) {
                return Err(OrgError::Invalid(format!(
                    "duplicate employee_id `{}`",
                    employee.employee_id
                )));
            }
            for (channel, user_id) in &employee.channel_identities {
                if channel.is_empty() || user_id.trim().is_empty() {
                    return Err(OrgError::Invalid(format!(
                        "employee `{}` has an empty channel name or user id in channel_identities",
                        employee.employee_id
                    )));
                }
                // One address, one person: otherwise an inbound message could not be
                // attributed. The same id on two different channels is fine.
                if !addresses.insert((channel, user_id.as_str())) {
                    return Err(OrgError::Invalid(format!(
                        "`{user_id}` on channel `{channel}` is assigned to more than one employee"
                    )));
                }
            }
        }
        for employee in &employees {
            if let Some(manager_id) = &employee.manager_id {
                if !ids.contains(manager_id.as_str()) {
                    return Err(OrgError::Invalid(format!(
                        "employee `{}` reports to unknown manager `{}`",
                        employee.employee_id, manager_id
                    )));
                }
            }
        }
        Ok(Self { employees })
    }

    fn names_of(employee: &EmployeeProfile) -> impl Iterator<Item = &str> {
        std::iter::once(employee.name.as_str()).chain(employee.aliases.iter().map(String::as_str))
    }
}

/// Expand `${VAR}` and `${VAR:-default}`. Like the shell's `:-`, an empty value counts
/// as unset, so a blank `SOME_USER_ID=` line in `.env` still falls back.
fn expand_placeholders(
    input: &str,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<String, OrgError> {
    let mut output = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        output.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| OrgError::Invalid(format!("unterminated placeholder in `{input}`")))?;
        let body = &after[..end];
        let (key, default) = match body.split_once(":-") {
            Some((key, default)) => (key.trim(), Some(default)),
            None => (body.trim(), None),
        };
        let value = env(key)
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        match (value, default) {
            (Some(value), _) => output.push_str(&value),
            (None, Some(default)) => output.push_str(default),
            (None, None) => {
                return Err(OrgError::Invalid(format!(
                    "environment variable `{key}` is required by the org directory but is not set"
                )))
            }
        }
        rest = &after[end + 1..];
    }
    output.push_str(rest);
    Ok(output)
}

fn normalize(name: &str) -> String {
    name.trim().to_lowercase()
}

#[async_trait]
impl OrgDirectory for YamlOrgDirectory {
    async fn list_employees(&self) -> Result<Vec<EmployeeProfile>, OrgError> {
        Ok(self.employees.clone())
    }

    async fn get_employee(&self, employee_id: &str) -> Result<Option<EmployeeProfile>, OrgError> {
        Ok(self
            .employees
            .iter()
            .find(|e| e.employee_id == employee_id)
            .cloned())
    }

    async fn find_by_channel_address(
        &self,
        address: &ChannelAddress,
    ) -> Result<Option<EmployeeProfile>, OrgError> {
        Ok(self
            .employees
            .iter()
            .find(|e| e.owns_address(address))
            .cloned())
    }

    async fn resolve_by_name(
        &self,
        name_or_alias: &str,
    ) -> Result<Option<EmployeeProfile>, OrgError> {
        let needle = normalize(name_or_alias);
        if needle.is_empty() {
            return Ok(None);
        }

        // 1. Exact match on employee id, name, or alias.
        let exact: Vec<&EmployeeProfile> = self
            .employees
            .iter()
            .filter(|e| {
                normalize(&e.employee_id) == needle
                    || Self::names_of(e).any(|n| normalize(n) == needle)
            })
            .collect();
        if let [only] = exact.as_slice() {
            return Ok(Some((*only).clone()));
        }
        if exact.len() > 1 {
            return Ok(None);
        }

        // 2. Loose match ("王小明先生", "小明的助理"): accept only if unambiguous.
        let loose: Vec<&EmployeeProfile> = self
            .employees
            .iter()
            .filter(|e| {
                Self::names_of(e).any(|n| {
                    let n = normalize(n);
                    !n.is_empty() && (needle.contains(&n) || n.contains(&needle))
                })
            })
            .collect();
        match loose.as_slice() {
            [only] => Ok(Some((*only).clone())),
            _ => Ok(None),
        }
    }

    async fn find_mentioned(&self, text: &str) -> Result<Vec<EmployeeProfile>, OrgError> {
        let haystack = text.to_lowercase();
        Ok(self
            .employees
            .iter()
            .filter(|e| {
                Self::names_of(e).any(|n| {
                    let n = normalize(n);
                    !n.is_empty() && haystack.contains(&n)
                })
            })
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::schemas::EmployeeRole;

    fn demo() -> YamlOrgDirectory {
        YamlOrgDirectory::from_yaml_str_with_env(DEFAULT_ORG_DIRECTORY_YAML, |_| None)
            .expect("bundled roster is valid")
    }

    #[tokio::test]
    async fn bundled_roster_matches_the_demo_cast() {
        let org = demo();
        let boss = org
            .get_employee("emp_boss")
            .await
            .expect("ok")
            .expect("boss");
        assert_eq!(boss.name, "陳總經理");
        assert_eq!(boss.role, EmployeeRole::Executive);
        // No env vars: only the simulator identity is bound; the empty external one is
        // dropped instead of becoming an empty id.
        assert_eq!(
            boss.channel_identities,
            BTreeMap::from([(ChannelId::new("simulator"), "sim_boss".to_string())])
        );

        let ming = org
            .get_employee("emp_ming")
            .await
            .expect("ok")
            .expect("ming");
        assert_eq!(ming.aliases, vec!["小明", "業務小明", "Ming"]);
        assert_eq!(ming.manager_id.as_deref(), Some("emp_boss"));
        assert_eq!(
            ming.allowed_tools,
            vec![
                "query_crm_quotes",
                "check_calendar",
                "create_calendar_meeting",
                "draft_client_email"
            ]
        );

        let lin = org.get_employee("emp_lin").await.expect("ok").expect("lin");
        assert_eq!(lin.department, "法務部");
        assert_eq!(lin.allowed_tools, vec!["query_contract_templates"]);
    }

    async fn who_is(org: &YamlOrgDirectory, channel: &str, user_id: &str) -> Option<String> {
        org.find_by_channel_address(&ChannelAddress::new(channel, user_id))
            .await
            .expect("ok")
            .map(|e| e.employee_id)
    }

    #[tokio::test]
    async fn env_placeholders_bind_additional_channel_identities() {
        let org = YamlOrgDirectory::from_yaml_str_with_env(DEFAULT_ORG_DIRECTORY_YAML, |key| {
            match key {
                "BOSS_LINE_USER_ID" => Some("Uboss123".to_string()),
                "STAFF_MING_LINE_USER_ID" => Some("   ".to_string()), // blank => unbound
                _ => None,
            }
        })
        .expect("valid");

        // The boss is now one person with two addresses.
        assert_eq!(
            who_is(&org, "line", "Uboss123").await.as_deref(),
            Some("emp_boss")
        );
        assert_eq!(
            who_is(&org, "simulator", "sim_boss").await.as_deref(),
            Some("emp_boss")
        );
        // An address is (channel, id): the right id on the wrong channel is nobody.
        assert_eq!(who_is(&org, "simulator", "Uboss123").await, None);
        assert_eq!(who_is(&org, "line", "sim_boss").await, None);

        let ming = org
            .get_employee("emp_ming")
            .await
            .expect("ok")
            .expect("ming");
        assert_eq!(ming.identity_on(&ChannelId::new("line")), None);
        assert_eq!(
            ming.identity_on(&ChannelId::new("simulator")),
            Some("sim_ming")
        );
    }

    #[tokio::test]
    async fn the_same_user_id_may_exist_on_two_channels() {
        let yaml = r#"
employees:
  - { employee_id: a, name: A, role: Staff, department: d, channel_identities: { chat: "42" } }
  - { employee_id: b, name: B, role: Staff, department: d, channel_identities: { pager: "42" } }
  - { employee_id: c, name: C, role: Staff, department: d }
"#;
        let org = YamlOrgDirectory::from_yaml_str_with_env(yaml, |_| None).expect("valid");
        assert_eq!(who_is(&org, "chat", "42").await.as_deref(), Some("a"));
        assert_eq!(who_is(&org, "pager", "42").await.as_deref(), Some("b"));
        // Not bound anywhere is allowed (not onboarded yet); they just cannot be reached.
        let c = org.get_employee("c").await.expect("ok").expect("c");
        assert!(c.channel_identities.is_empty());
    }

    #[test]
    fn placeholder_expansion_edge_cases() {
        let none = |_: &str| None;
        assert_eq!(expand_placeholders("plain", &none).expect("ok"), "plain");
        assert_eq!(
            expand_placeholders("${X:-fallback}", &none).expect("ok"),
            "fallback"
        );
        assert!(expand_placeholders("${REQUIRED}", &none).is_err());
        assert!(expand_placeholders("${BROKEN", &none).is_err());
        let some = |key: &str| (key == "X").then(|| "value".to_string());
        assert_eq!(
            expand_placeholders("a-${X}-b", &some).expect("ok"),
            "a-value-b"
        );
    }

    #[tokio::test]
    async fn names_and_aliases_resolve() {
        let org = demo();
        for name in [
            "小明",
            "王小明",
            "業務小明",
            "ming",
            " Ming ",
            "王小明先生",
            "emp_ming",
        ] {
            let found = org.resolve_by_name(name).await.expect("ok");
            assert_eq!(
                found.map(|e| e.employee_id),
                Some("emp_ming".to_string()),
                "`{name}` should resolve to 王小明"
            );
        }
        assert!(org
            .resolve_by_name("不存在的人")
            .await
            .expect("ok")
            .is_none());
        assert!(org.resolve_by_name("").await.expect("ok").is_none());

        let mentioned = org
            .find_mentioned("請美玲看一下合約，再請小明約客戶")
            .await
            .expect("ok");
        let ids: Vec<_> = mentioned.iter().map(|e| e.employee_id.as_str()).collect();
        assert_eq!(ids, vec!["emp_ming", "emp_lin"]);
    }

    #[tokio::test]
    async fn reporting_chain_is_directional() {
        let org = demo();
        assert!(org
            .is_in_reporting_chain("emp_boss", "emp_ming")
            .await
            .expect("ok"));
        assert!(!org
            .is_in_reporting_chain("emp_ming", "emp_boss")
            .await
            .expect("ok"));
        assert!(!org
            .is_in_reporting_chain("emp_ming", "emp_lin")
            .await
            .expect("ok"));
        assert!(!org
            .is_in_reporting_chain("emp_boss", "emp_boss")
            .await
            .expect("ok"));
    }

    #[test]
    fn invalid_directories_are_rejected() {
        let duplicate = r#"
employees:
  - { employee_id: a, name: A, role: Staff, department: d, channel_identities: { chat: u1 } }
  - { employee_id: a, name: B, role: Staff, department: d, channel_identities: { chat: u2 } }
"#;
        assert!(YamlOrgDirectory::from_yaml_str_with_env(duplicate, |_| None).is_err());

        let dangling_manager = r#"
employees:
  - { employee_id: a, name: A, role: Staff, department: d, manager_id: ghost }
"#;
        assert!(YamlOrgDirectory::from_yaml_str_with_env(dangling_manager, |_| None).is_err());

        let shared_address = r#"
employees:
  - { employee_id: a, name: A, role: Staff, department: d, channel_identities: { chat: u1 } }
  - { employee_id: b, name: B, role: Staff, department: d, channel_identities: { Chat: u1 } }
"#;
        assert!(YamlOrgDirectory::from_yaml_str_with_env(shared_address, |_| None).is_err());

        // A file written for the previous single-channel schema fails loudly.
        let legacy = r#"
employees:
  - { employee_id: a, name: A, role: Staff, department: d, legacy_user_id: u1 }
"#;
        assert!(YamlOrgDirectory::from_yaml_str_with_env(legacy, |_| None).is_err());
    }
}
