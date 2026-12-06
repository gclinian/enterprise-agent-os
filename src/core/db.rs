//! Persistence ports (`TaskRepository`, `AuditRepository`) and their SQLite adapters.
//!
//! The workflow engine only ever sees the traits. Moving to Postgres means adding
//! `PgTaskRepository` / `PgAuditRepository` next to the SQLite ones; nothing above this
//! module changes.
//!
//! All SQL is runtime-checked (`sqlx::query`), never the `query!` macros, so the crate
//! builds and tests without a database or `DATABASE_URL`.

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow};
use sqlx::{Row, SqlitePool};
use thiserror::Error;

use super::schemas::{AuditRecord, ChannelAddress, ProposedAction, TaskContract, TaskStatus};

#[derive(Debug, Error)]
pub enum DbError {
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("could not prepare database location: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt row in `{table}`: {reason}")]
    Corrupt { table: &'static str, reason: String },
    #[error("could not encode `{field}` as JSON: {reason}")]
    Encode { field: &'static str, reason: String },
}

/// Versioned, embedded migrations. `include_str!` keeps the binary self-contained and
/// makes cargo rebuild when a migration file changes.
const MIGRATIONS: &[(&str, &str)] = &[
    ("0001_init", include_str!("../../migrations/0001_init.sql")),
    (
        "0002_task_reply_address",
        include_str!("../../migrations/0002_task_reply_address.sql"),
    ),
];

/// Open (creating if needed) the SQLite database and bring the schema up to date.
pub async fn connect(database_url: &str) -> Result<SqlitePool, DbError> {
    let in_memory = database_url.contains(":memory:") || database_url.contains("mode=memory");

    let mut options = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));

    let pool_options = if in_memory {
        // An in-memory database lives and dies with its connection, so pin exactly one
        // connection and never recycle it.
        SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
    } else {
        if let Some(parent) = options.get_filename().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        options = options.journal_mode(SqliteJournalMode::Wal);
        SqlitePoolOptions::new().max_connections(5)
    };

    let pool = pool_options.connect_with(options).await?;
    run_migrations(&pool).await?;
    Ok(pool)
}

/// Apply every migration that has not been recorded in `schema_migrations` yet.
pub async fn run_migrations(pool: &SqlitePool) -> Result<(), DbError> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version    TEXT PRIMARY KEY NOT NULL,
            applied_at TEXT NOT NULL
        )",
    )
    .execute(pool)
    .await?;

    for (version, sql) in MIGRATIONS {
        let mut tx = pool.begin().await?;
        let already_applied: Option<String> =
            sqlx::query_scalar("SELECT version FROM schema_migrations WHERE version = ?")
                .bind(version)
                .fetch_optional(&mut *tx)
                .await?;
        if already_applied.is_some() {
            continue;
        }
        sqlx::raw_sql(sql).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)")
            .bind(version)
            .bind(Utc::now())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        tracing::info!(migration = version, "applied database migration");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Ports
// ---------------------------------------------------------------------------

#[async_trait]
pub trait TaskRepository: Send + Sync {
    async fn insert(&self, task: &TaskContract) -> Result<(), DbError>;

    async fn get(&self, task_id: &str) -> Result<Option<TaskContract>, DbError>;

    /// Newest first.
    async fn list_recent(&self, limit: u32) -> Result<Vec<TaskContract>, DbError>;

    async fn list_by_status(&self, statuses: &[TaskStatus]) -> Result<Vec<TaskContract>, DbError>;

    /// Persist every mutable field of `task` (identity, objective and the reply
    /// address are fixed at insert), but only if the stored row is still in
    /// `expected_status` (compare-and-swap). Returns `false` when another actor moved
    /// the task first — this is what makes a double-tapped "Approve" execute once.
    async fn update_if_status(
        &self,
        task: &TaskContract,
        expected_status: TaskStatus,
    ) -> Result<bool, DbError>;
}

#[async_trait]
pub trait AuditRepository: Send + Sync {
    /// Append-only: there is deliberately no update or delete on this port.
    async fn append(&self, record: &AuditRecord) -> Result<(), DbError>;

    /// Newest first.
    async fn list_recent(&self, limit: u32) -> Result<Vec<AuditRecord>, DbError>;

    /// Oldest first (the order things happened).
    async fn list_for_task(&self, task_id: &str) -> Result<Vec<AuditRecord>, DbError>;
}

// ---------------------------------------------------------------------------
// SQLite adapters
// ---------------------------------------------------------------------------

const TASK_COLUMNS: &str = "task_id, requester_id, assignee_id, objective, status, prep_findings, \
     proposed_actions, execution_results, final_report, reply_channel, reply_user_id, \
     created_at, updated_at";

const AUDIT_COLUMNS: &str = "id, timestamp, task_id, actor_id, on_behalf_of_id, agent_name, \
     action_type, tool_name, detail_json, status";

#[derive(Debug, Clone)]
pub struct SqliteTaskRepository {
    pool: SqlitePool,
}

impl SqliteTaskRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

fn encode_json<T: serde::Serialize>(field: &'static str, value: &T) -> Result<String, DbError> {
    serde_json::to_string(value).map_err(|e| DbError::Encode {
        field,
        reason: e.to_string(),
    })
}

fn corrupt_task(reason: impl ToString) -> DbError {
    DbError::Corrupt {
        table: "tasks",
        reason: reason.to_string(),
    }
}

fn task_from_row(row: &SqliteRow) -> Result<TaskContract, DbError> {
    let status: String = row.try_get("status")?;
    let proposed_actions: String = row.try_get("proposed_actions")?;
    let execution_results: String = row.try_get("execution_results")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let reply_channel: Option<String> = row.try_get("reply_channel")?;
    let reply_user_id: Option<String> = row.try_get("reply_user_id")?;
    // Both halves or nothing: half an address cannot be routed.
    let reply_to = match (reply_channel, reply_user_id) {
        (Some(channel), Some(user_id)) => Some(ChannelAddress::new(channel, user_id)),
        _ => None,
    };

    Ok(TaskContract {
        task_id: row.try_get("task_id")?,
        requester_id: row.try_get("requester_id")?,
        assignee_id: row.try_get("assignee_id")?,
        objective: row.try_get("objective")?,
        status: status.parse::<TaskStatus>().map_err(corrupt_task)?,
        prep_findings: row.try_get("prep_findings")?,
        proposed_actions: serde_json::from_str::<Vec<ProposedAction>>(&proposed_actions)
            .map_err(|e| corrupt_task(format!("proposed_actions: {e}")))?,
        execution_results: serde_json::from_str::<Vec<serde_json::Value>>(&execution_results)
            .map_err(|e| corrupt_task(format!("execution_results: {e}")))?,
        final_report: row.try_get("final_report")?,
        reply_to,
        created_at,
        updated_at,
    })
}

#[async_trait]
impl TaskRepository for SqliteTaskRepository {
    async fn insert(&self, task: &TaskContract) -> Result<(), DbError> {
        let proposed_actions = encode_json("proposed_actions", &task.proposed_actions)?;
        let execution_results = encode_json("execution_results", &task.execution_results)?;
        sqlx::query(
            "INSERT INTO tasks (task_id, requester_id, assignee_id, objective, status, \
             prep_findings, proposed_actions, execution_results, final_report, \
             reply_channel, reply_user_id, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&task.task_id)
        .bind(&task.requester_id)
        .bind(&task.assignee_id)
        .bind(&task.objective)
        .bind(task.status.as_str())
        .bind(&task.prep_findings)
        .bind(proposed_actions)
        .bind(execution_results)
        .bind(&task.final_report)
        .bind(task.reply_to.as_ref().map(|a| a.channel.as_str()))
        .bind(task.reply_to.as_ref().map(|a| a.user_id.as_str()))
        .bind(task.created_at)
        .bind(task.updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskContract>, DbError> {
        let sql = format!("SELECT {TASK_COLUMNS} FROM tasks WHERE task_id = ?");
        let row = sqlx::query(&sql)
            .bind(task_id)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(task_from_row).transpose()
    }

    async fn list_recent(&self, limit: u32) -> Result<Vec<TaskContract>, DbError> {
        let sql = format!(
            "SELECT {TASK_COLUMNS} FROM tasks ORDER BY created_at DESC, rowid DESC LIMIT ?"
        );
        let rows = sqlx::query(&sql)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(task_from_row).collect()
    }

    async fn list_by_status(&self, statuses: &[TaskStatus]) -> Result<Vec<TaskContract>, DbError> {
        if statuses.is_empty() {
            return Ok(Vec::new());
        }
        // Only `?` placeholders are interpolated; values are always bound.
        let placeholders = vec!["?"; statuses.len()].join(", ");
        let sql = format!(
            "SELECT {TASK_COLUMNS} FROM tasks WHERE status IN ({placeholders}) ORDER BY created_at ASC, rowid ASC"
        );
        let mut query = sqlx::query(&sql);
        for status in statuses {
            query = query.bind(status.as_str());
        }
        let rows = query.fetch_all(&self.pool).await?;
        rows.iter().map(task_from_row).collect()
    }

    async fn update_if_status(
        &self,
        task: &TaskContract,
        expected_status: TaskStatus,
    ) -> Result<bool, DbError> {
        let proposed_actions = encode_json("proposed_actions", &task.proposed_actions)?;
        let execution_results = encode_json("execution_results", &task.execution_results)?;
        let result = sqlx::query(
            "UPDATE tasks SET status = ?, prep_findings = ?, proposed_actions = ?, \
             execution_results = ?, final_report = ?, updated_at = ? \
             WHERE task_id = ? AND status = ?",
        )
        .bind(task.status.as_str())
        .bind(&task.prep_findings)
        .bind(proposed_actions)
        .bind(execution_results)
        .bind(&task.final_report)
        .bind(task.updated_at)
        .bind(&task.task_id)
        .bind(expected_status.as_str())
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }
}

#[derive(Debug, Clone)]
pub struct SqliteAuditRepository {
    pool: SqlitePool,
}

impl SqliteAuditRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

fn audit_from_row(row: &SqliteRow) -> Result<AuditRecord, DbError> {
    Ok(AuditRecord {
        id: row.try_get("id")?,
        timestamp: row.try_get("timestamp")?,
        task_id: row.try_get("task_id")?,
        actor_id: row.try_get("actor_id")?,
        on_behalf_of_id: row.try_get("on_behalf_of_id")?,
        agent_name: row.try_get("agent_name")?,
        action_type: row.try_get("action_type")?,
        tool_name: row.try_get("tool_name")?,
        detail_json: row.try_get("detail_json")?,
        status: row.try_get("status")?,
    })
}

#[async_trait]
impl AuditRepository for SqliteAuditRepository {
    async fn append(&self, record: &AuditRecord) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO audit_logs (id, timestamp, task_id, actor_id, on_behalf_of_id, \
             agent_name, action_type, tool_name, detail_json, status) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(record.timestamp)
        .bind(&record.task_id)
        .bind(&record.actor_id)
        .bind(&record.on_behalf_of_id)
        .bind(&record.agent_name)
        .bind(&record.action_type)
        .bind(&record.tool_name)
        .bind(&record.detail_json)
        .bind(&record.status)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_recent(&self, limit: u32) -> Result<Vec<AuditRecord>, DbError> {
        // `rowid` is insertion order, which stays correct even when timestamps tie.
        let sql = format!("SELECT {AUDIT_COLUMNS} FROM audit_logs ORDER BY rowid DESC LIMIT ?");
        let rows = sqlx::query(&sql)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(audit_from_row).collect()
    }

    async fn list_for_task(&self, task_id: &str) -> Result<Vec<AuditRecord>, DbError> {
        let sql =
            format!("SELECT {AUDIT_COLUMNS} FROM audit_logs WHERE task_id = ? ORDER BY rowid ASC");
        let rows = sqlx::query(&sql)
            .bind(task_id)
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(audit_from_row).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    async fn memory_pool() -> SqlitePool {
        connect("sqlite::memory:").await.expect("in-memory db")
    }

    fn sample_audit(task_id: &str, action_type: &str) -> AuditRecord {
        AuditRecord {
            id: Uuid::new_v4().to_string(),
            timestamp: Utc::now(),
            task_id: task_id.to_string(),
            actor_id: "emp_ming".into(),
            on_behalf_of_id: "emp_boss".into(),
            agent_name: "PersonalAgent".into(),
            action_type: action_type.to_string(),
            tool_name: Some("query_crm_quotes".into()),
            detail_json: "{}".into(),
            status: "SUCCESS".into(),
        }
    }

    #[tokio::test]
    async fn migrations_are_idempotent() {
        let pool = memory_pool().await;
        run_migrations(&pool).await.expect("second run is a no-op");
        let applied: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations")
            .fetch_one(&pool)
            .await
            .expect("count");
        assert_eq!(applied, MIGRATIONS.len() as i64);
    }

    #[tokio::test]
    async fn task_round_trip_and_compare_and_swap() {
        let repo = SqliteTaskRepository::new(memory_pool().await);
        let mut task = TaskContract::new_dispatched("t1", "emp_boss", "emp_ming", "確認報價");
        task.reply_to = Some(ChannelAddress::new("chat", "U-boss"));
        repo.insert(&task).await.expect("insert");

        let loaded = repo.get("t1").await.expect("get").expect("exists");
        assert_eq!(loaded.objective, "確認報價");
        assert_eq!(loaded.reply_to, task.reply_to);
        assert_eq!(loaded.status, TaskStatus::Dispatched);
        assert_eq!(
            loaded.created_at.timestamp_millis(),
            task.created_at.timestamp_millis()
        );

        let previous = task.transition(TaskStatus::PrepRunning).expect("legal");
        task.prep_findings = Some("• 重點".into());
        task.proposed_actions.push(ProposedAction {
            action_id: "act_1".into(),
            tool_name: "create_calendar_meeting".into(),
            arguments: serde_json::json!({"title": "會議"}),
            human_summary: "建立會議".into(),
        });
        assert!(repo.update_if_status(&task, previous).await.expect("cas"));
        // A second writer that still believes the task is Dispatched loses the race.
        assert!(!repo.update_if_status(&task, previous).await.expect("cas"));

        let loaded = repo.get("t1").await.expect("get").expect("exists");
        assert_eq!(loaded.status, TaskStatus::PrepRunning);
        assert_eq!(loaded.proposed_actions, task.proposed_actions);
        assert_eq!(
            loaded.reply_to, task.reply_to,
            "updates leave the reply address alone"
        );
        assert!(repo.get("missing").await.expect("get").is_none());

        // A task without a reply address round-trips as `None`.
        let bare = TaskContract::new_dispatched("t2", "emp_boss", "emp_ming", "無回覆位址");
        repo.insert(&bare).await.expect("insert");
        let loaded_bare = repo.get("t2").await.expect("get").expect("exists");
        assert_eq!(loaded_bare.reply_to, None);

        let by_status = repo
            .list_by_status(&[TaskStatus::PrepRunning, TaskStatus::Approved])
            .await
            .expect("list");
        assert_eq!(by_status.len(), 1);
        assert!(repo.list_by_status(&[]).await.expect("list").is_empty());
    }

    #[tokio::test]
    async fn audit_log_is_append_only_at_the_database_level() {
        let pool = memory_pool().await;
        let repo = SqliteAuditRepository::new(pool.clone());
        repo.append(&sample_audit("t1", "TOOL_CALL"))
            .await
            .expect("append");
        repo.append(&sample_audit("t1", "HITL_APPROVED"))
            .await
            .expect("append");
        repo.append(&sample_audit("t2", "TOOL_CALL"))
            .await
            .expect("append");

        let update = sqlx::query("UPDATE audit_logs SET status = 'TAMPERED'")
            .execute(&pool)
            .await;
        assert!(update.is_err(), "UPDATE must be rejected by the trigger");
        let delete = sqlx::query("DELETE FROM audit_logs").execute(&pool).await;
        assert!(delete.is_err(), "DELETE must be rejected by the trigger");

        let for_task = repo.list_for_task("t1").await.expect("list");
        assert_eq!(
            for_task
                .iter()
                .map(|r| r.action_type.as_str())
                .collect::<Vec<_>>(),
            vec!["TOOL_CALL", "HITL_APPROVED"]
        );
        let recent = repo.list_recent(10).await.expect("list");
        assert_eq!(recent.len(), 3);
        assert_eq!(recent[0].task_id, "t2", "newest first");
        assert!(recent.iter().all(|r| r.status == "SUCCESS"));
    }
}
