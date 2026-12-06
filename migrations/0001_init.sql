-- enterprise-agent-os: initial schema.
-- Plain ANSI-ish SQL on purpose so the same shape ports to Postgres with minimal edits
-- (TEXT timestamps -> TIMESTAMPTZ, JSON-in-TEXT -> JSONB, triggers -> REVOKE UPDATE/DELETE).

CREATE TABLE tasks (
    task_id            TEXT PRIMARY KEY NOT NULL,
    requester_id       TEXT NOT NULL,
    assignee_id        TEXT NOT NULL,
    objective          TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN (
                           'Dispatched', 'PrepRunning', 'AwaitingApproval',
                           'Approved', 'Rejected', 'Completed', 'Failed')),
    prep_findings      TEXT,
    proposed_actions   TEXT NOT NULL DEFAULT '[]',   -- JSON array of ProposedAction
    execution_results  TEXT NOT NULL DEFAULT '[]',   -- JSON array
    final_report       TEXT,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE INDEX idx_tasks_status ON tasks (status);
CREATE INDEX idx_tasks_created_at ON tasks (created_at);
CREATE INDEX idx_tasks_assignee ON tasks (assignee_id);

CREATE TABLE audit_logs (
    id               TEXT PRIMARY KEY NOT NULL,
    timestamp        TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    actor_id         TEXT NOT NULL,
    on_behalf_of_id  TEXT NOT NULL,
    agent_name       TEXT NOT NULL,
    action_type      TEXT NOT NULL,
    tool_name        TEXT,
    detail_json      TEXT NOT NULL,
    status           TEXT NOT NULL
);

CREATE INDEX idx_audit_logs_task ON audit_logs (task_id);
CREATE INDEX idx_audit_logs_action ON audit_logs (action_type);

-- The audit trail is append-only: the database itself refuses rewrites, so no
-- application bug (or compromised agent) can edit history.
CREATE TRIGGER audit_logs_no_update
BEFORE UPDATE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only');
END;

CREATE TRIGGER audit_logs_no_delete
BEFORE DELETE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only');
END;
