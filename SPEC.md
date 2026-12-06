# Role & Objective
You are a Principal Rust & AI Systems Engineer. Build an extensible, production-structured **Enterprise Multi-Agent System MVP** (`enterprise-agent-os`) in **Rust**.

The immediate Demo Goal: A Boss sends a natural language instruction (text or voice message) via **LINE** to assign a task to a subordinate. The system's **Supervisor Agent** parses the instruction, resolves the subordinate from the Org Directory, and dispatches a structured `TaskContract` to the subordinate's **Personal Agent**. The subordinate's Personal Agent runs read-only prep work (e.g., querying mock CRM quotes and checking calendar availability), drafts an execution plan, and pauses durably in SQLite for **Human-in-the-Loop (HITL)** approval by pushing a **LINE Flex Message Approval Card** to the subordinate. Once the subordinate taps "Approve", the system resumes the task from SQLite, executes the approved write action (creates the meeting), and pushes a structured completion report back to the Boss via LINE.

The Architectural Goal: Enforce strict Hexagonal Architecture (Ports & Adapters) and Rust type safety so this MVP scales seamlessly into a multi-tenant Enterprise Control Plane (swapping SQLite for Postgres, LINE for Slack/Teams, Mock Tools for `rmcp` MCP Servers, YAML Org for Okta/OpenFGA) without rewriting core orchestration logic.

---

# Tech Stack & Crate Selection
Use Rust 2021/2024 edition (stable) with mainstream, well-supported crates only:
- **Web & Async Runtime:** `axum` (0.7 or 0.8), `tokio` (full), `tower-http` (cors, trace)
- **Database:** `sqlx` (`runtime-tokio`, `sqlite`, `chrono`, `uuid`) — **IMPORTANT:** Use runtime `sqlx::query` / `sqlx::query_as` (do NOT use compile-time `sqlx::query!` macros so builds and tests succeed without a pre-existing DB or `DATABASE_URL`).
- **HTTP Client (LLM & LINE):** `reqwest` (`json`, `multipart`, `rustls-tls`) — Do NOT use obscure third-party Rust LINE SDKs; implement the LINE Messaging API v3 client directly with `reqwest` + `hmac` + `sha2` + `base64`.
- **Serialization & Config:** `serde`, `serde_json`, `serde_yaml`, `dotenvy`
- **Core Utilities:** `async-trait`, `thiserror`, `anyhow`, `uuid` (v4), `chrono` (serde), `tracing`, `tracing-subscriber` (`env-filter`), `urlencoding` (or `serde_urlencoded`)

---

# Directory Structure & Module Boundaries

```text
enterprise-agent-os/
├── Cargo.toml
├── .env.example
├── README.md
├── config/
│   └── org_directory.yaml
├── migrations/
│   └── 0001_init.sql
├── src/
│   ├── main.rs                     # Entrypoint, Axum router, graceful startup
│   ├── config.rs                   # Typed AppConfig loaded from env
│   ├── error.rs                    # AppError implementing Axum IntoResponse
│   ├── core/
│   │   ├── mod.rs
│   │   ├── schemas.rs              # Strongly typed domain models & enums
│   │   ├── db.rs                   # SQLite pool, auto-migration, Task & Audit repositories
│   │   ├── org.rs                  # OrgDirectory trait + YamlOrgDirectory
│   │   └── audit.rs                # Immutable AuditLogger service
│   ├── llm/
│   │   ├── mod.rs
│   │   ├── client.rs               # LlmClient trait + OpenAiCompatibleClient (Chat + Tool Calling + Audio STT)
│   │   └── router.rs               # ModelRouter (Supervisor tier vs Staff tier vs STT)
│   ├── channels/
│   │   ├── mod.rs
│   │   ├── base.rs                 # MessagingChannel trait + InMemorySimulatorChannel
│   │   ├── line.rs                 # LineChannelAdapter (HMAC-SHA256 verify, push, audio blob download)
│   │   └── flex_templates.rs       # LINE Flex Message JSON builders (Approval Card & Boss Report Card)
│   ├── tools/
│   │   ├── mod.rs
│   │   ├── base.rs                 # ToolRiskLevel, ToolExecutionContext, EnterpriseTool, ToolProvider, ToolRegistry
│   │   ├── mock_enterprise.rs      # LocalMockToolProvider (CRM quotes, Calendar check/create, Email draft)
│   │   └── mcp_bridge.rs           # MCP-ready adapter boundary designed for drop-in `rmcp` integration
│   ├── agents/
│   │   ├── mod.rs
│   │   ├── supervisor.rs           # SupervisorAgent (intent parsing, org routing, executive synthesis)
│   │   ├── personal_agent.rs       # PersonalAgent (bounded ReAct read-only prep loop + action drafting)
│   │   └── workflow.rs             # Durable TaskWorkflowEngine (SQLite-backed state machine with HITL pause/resume)
│   └── web/
│       ├── mod.rs                  # Dashboard & Simulator HTTP handlers
│       └── dashboard.html          # Embedded via include_str!("dashboard.html")
└── tests/
    └── end_to_end.rs               # Integration tests with MockLlmClient + InMemoryChannel


Detailed Component Specifications

1. Core Domain Models (src/core/schemas.rs)

Use Rust enums to make illegal states unrepresentable:

⚬ EmployeeRole: Executive, Manager, Staff
⚬ EmployeeProfile: employee_id, name, aliases: Vec<String>, role: EmployeeRole, department, manager_id: Option<String>, line_user_id: String, allowed_tools: Vec<String>
⚬ TaskStatus: Dispatched, PrepRunning, AwaitingApproval, Approved, Rejected, Completed, Failed
⚬ ProposedAction: action_id, tool_name, arguments: serde_json::Value, human_summary: String
⚬ TaskContract (A2A-ready): task_id: String, requester_id: String, assignee_id: String, objective: String, status: TaskStatus, prep_findings: Option<String>, proposed_actions: Vec<ProposedAction>, execution_results: Vec<serde_json::Value>, final_report: Option<String>, created_at, updated_at
⚬ NormalizedEvent: channel-agnostic enum/struct supporting Text, Audio { message_id }, and Postback { action, task_id, comment }
⚬ AuditRecord: id, timestamp, task_id, actor_id, on_behalf_of_id, agent_name, action_type, tool_name: Option<String>, detail_json: String, status: String

2. Identity & Org Directory (src/core/org.rs & config/org_directory.yaml)

⚬ Define #[async_trait] pub trait OrgDirectory: Send + Sync and implement YamlOrgDirectory.
⚬ Pre-populate config/org_directory.yaml with Traditional Chinese demo roster (resolving env var placeholders or fallback simulator IDs):
  ⚬ emp_boss: 陳總經理 (role: Executive, line_user_id from BOSS_LINE_USER_ID or "sim_boss")
  ⚬ emp_ming: 王小明 (aliases: ["小明", "業務小明", "Ming"], role: Staff, department: "企業業務部", manager_id: "emp_boss", allowed_tools: ["query_crm_quotes", "check_calendar", "create_calendar_meeting", "draft_client_email"], line_user_id from STAFF_MING_LINE_USER_ID or "sim_ming")
  ⚬ emp_lin: 林美玲 (aliases: ["美玲", "法務美玲"], role: Staff, department: "法務部", manager_id: "emp_boss", allowed_tools: ["query_contract_templates"]) — demonstrates permission isolation.

3. Permission-Aware Tool Layer & rmcp Extension Boundary (src/tools/)

⚬ Define ToolRiskLevel { ReadOnly, WriteRequiresApproval }.
⚬ Define ToolExecutionContext { actor_id, on_behalf_of_id, allowed_tools: HashSet<String>, task_id, approval_granted: bool }.
⚬ Define ToolDefinition { name, description, parameters_schema: serde_json::Value, risk_level: ToolRiskLevel } (aligned directly with MCP Tool JSON Schema format).
⚬ Define #[async_trait] pub trait ToolProvider: Send + Sync with list_tools() and call_tool(name, args).
⚬ ToolRegistry aggregates multiple ToolProviders and enforces three hard security invariants on every execute(ctx, name, args) call:
  1. Authorization: ctx.allowed_tools.contains(name) — otherwise log "PERMISSION_DENIED" to audit_logs and return ToolError::PermissionDenied.
  2. HITL Gate Enforcement: If tool is WriteRequiresApproval and !ctx.approval_granted, log "BLOCKED_UNAPPROVED_WRITE" and return ToolError::ApprovalRequired.
  3. Audit Logging: Automatically record every permitted call and result into audit_logs.
⚬ mock_enterprise.rs (LocalMockToolProvider): Thread-safe in-memory state (Arc<RwLock<MockEnterpriseState>>) pre-populated with Taiwanese B2B data:
  ⚬ query_crm_quotes(client_name) (ReadOnly): 大安科技 (Q3報價 120萬, 聯絡人李副總, 備註待確認 SLA 條款), 信義雲端 (Q3報價 85萬, 聯絡人張經理).
  ⚬ check_calendar(employee_id, date_range) (ReadOnly): returns available slots (e.g., 下週三 14:00-15:00, 下週三 16:00-17:00).
  ⚬ create_calendar_meeting(employee_id, title, time_slot, attendees) (WriteRequiresApproval): persists meeting in state and returns meeting ID & confirmation.
  ⚬ draft_client_email(recipient, subject, body) (WriteRequiresApproval): saves draft and returns confirmation.
⚬ mcp_bridge.rs (McpToolProvider): Provide a clean, compiling adapter skeleton implementing ToolProvider with documented mapping to the official Rust MCP SDK (rmcp: list_tools -> ToolDefinition, call_tool -> CallToolRequestParam, risk-level policy mapping by tool name prefix or config) so attaching external MCP servers later requires zero changes to agents or workflows.

4. Unified LLM Client (src/llm/)

⚬ Define #[async_trait] pub trait LlmClient: Send + Sync supporting:
  ⚬ chat_completion(model, messages, tools, json_mode) -> Result<LlmResponse>
  ⚬ transcribe_audio(audio_bytes, filename) -> Result<String>
⚬ Implement OpenAiCompatibleClient using reqwest against LLM_BASE_URL (works seamlessly with OpenAI, Google Gemini OpenAI-compatible endpoint, LiteLLM, or OpenRouter).
⚬ Support model tiering via env: SUPERVISOR_MODEL, STAFF_MODEL, STT_MODEL.

5. Durable Workflow Engine & Agents (src/agents/)

Implement an explicit, durable state machine in TaskWorkflowEngine persisted to SQLite (migrations/0001_init.sql auto-run on startup):

1. handle_incoming_event(event: NormalizedEvent):
  ⚬ If Audio: download binary from channel -> transcribe via STT_MODEL -> audit log transcript -> continue as Text.
  ⚬ If Text from Executive or Manager:
    ⚬ SupervisorAgent::dispatch: calls SUPERVISOR_MODEL (JSON mode) to extract target employee and clear objective, resolves employee via OrgDirectory, persists TaskContract (Dispatched), immediately pushes ack to Boss ("已將任務派發給王小明的助理，待對方確認細節後立即回報。").
    ⚬ Transitions status to PrepRunning and invokes PersonalAgent::prepare:
      ⚬ Builds a ToolExecutionContext with approval_granted: false and strictly the subordinate's allowed_tools.
      ⚬ Runs a bounded ReAct loop (max 5 turns) using STAFF_MODEL, exposing ONLY ReadOnly tools for execution while providing schemas of WriteRequiresApproval tools so the agent outputs structured prep_findings (Traditional Chinese) and proposed_actions.
    ⚬ Persists prep_findings + proposed_actions, transitions status to AwaitingApproval, and pushes a LINE Flex Message Approval Card to the subordinate. Execution suspends cleanly (durable in SQLite).
  ⚬ If Postback (action=approve|reject&task_id=...):
    ⚬ Loads TaskContract from SQLite, validates status == AwaitingApproval and that sender matches assignee_id.
    ⚬ If approve: transitions to Approved, executes each ProposedAction through ToolRegistry with approval_granted: true (recording actor_id = assignee, on_behalf_of_id = requester), updates status to Completed, sends short confirmation to subordinate.
    ⚬ If reject: skips write tools, updates status to Rejected, notifies subordinate.
    ⚬ Calls SupervisorAgent::synthesize_report to craft a crisp Traditional Chinese executive summary and pushes a LINE Flex Message Completion Card back to the Boss.

6. LINE Channel Adapter & Flex Messages (src/channels/)

⚬ Define #[async_trait] pub trait MessagingChannel: Send + Sync with send_text, send_flex_card, and download_audio.
⚬ LineChannelAdapter:
  ⚬ Verify X-Line-Signature header using HMAC-SHA256 (hmac + sha2 + base64) against raw request body bytes.
  ⚬ Push messages to https://api.line.me/v2/bot/message/push.
  ⚬ Download audio content from https://api-data.line.me/v2/bot/message/{messageId}/content.
  ⚬ Always log incoming userId via tracing::info! so the developer can easily copy real LINE user IDs during initial setup.
⚬ flex_templates.rs:
  ⚬ Build valid LINE Flex Message bubble JSON for:
    1. Subordinate Approval Card: Header badge ("主管交辦任務 • 待核准"), objective, bulleted prep findings, proposed write action preview, and two Postback buttons: Green 核准並回報老闆 (action=approve&task_id=<id>) and Gray 退回 / 取消 (action=reject&task_id=<id>).
    2. Boss Completion Report Card: Header badge ("任務結案回報"), assignee name, status, findings, executed actions, and Task/Audit ID.
⚬ Dual-Channel / Simulator Fallback: If LINE_CHANNEL_ACCESS_TOKEN or LINE_CHANNEL_SECRET is empty, boot cleanly in Simulator Mode without panicking. When running with LINE configured, also mirror outbound messages into the in-memory simulator feed so the Dashboard can display them live.

7. Embedded Control Tower Dashboard & Dual-Phone Simulator (src/web/)

Serve GET /dashboard via include_str!("dashboard.html") — zero build step (HTML + Tailwind CDN + Vanilla JS), sleek dark enterprise theme with two views:

1. Live Control Tower (auto-polls GET /api/tasks, GET /api/audit-logs, GET /api/org every 1.5s):
  ⚬ Org Roster showing roles & tool permissions.
  ⚬ Live Task Pipeline cards showing status progression (Dispatched -> PrepRunning -> AwaitingApproval -> Completed).
  ⚬ Real-time Audit Trail stream showing every Agent handoff, Tool Call, Permission Check, and HITL Approval.
2. Dual-Phone Web Simulator (backed by POST /api/simulator/text, POST /api/simulator/postback, GET /api/simulator/messages):
  ⚬ Side-by-side chat UI for 老闆 (陳總經理) and 下屬 (王小明).
  ⚬ Renders Approval Cards with clickable 核准並回報老闆 / 退回 buttons and executes the exact same TaskWorkflowEngine + ToolRegistry + SQLite pipeline as real LINE.

Verification & Quality Requirements

1. Ensure clean, idiomatic Rust with zero unwrap() in request handlers or workflow paths (propagate errors via Result and thiserror).
2. Provide .env.example and a concise README.md with:
  ⚬ One-command startup in Simulator Mode (cargo run).
  ⚬ Steps to connect real LINE Messaging API + ngrok for live two-phone demo.
  ⚬ Brief guide on swapping LocalMockToolProvider to rmcp and SQLite to Postgres.
3. Implement comprehensive integration tests in tests/end_to_end.rs using a deterministic MockLlmClient and an in-memory SQLite DB (sqlite::memory:) verifying:
  ⚬ Happy Path: Boss text -> Supervisor dispatches -> Staff Personal Agent queries mock CRM & Calendar (read-only) -> persists AwaitingApproval & pushes Approval Card -> Staff sends approve postback -> write tool executes & persists meeting -> Boss receives completion report -> Audit log records full trace (actor_id & on_behalf_of_id).
  ⚬ Rejection Path: Staff sends reject postback -> write tool is NEVER executed -> task status is Rejected -> Boss is notified.
  ⚬ Security Invariant Tests:
    ⚬ Attempting to invoke a tool outside allowed_tools (e.g., emp_lin calling query_crm_quotes) fails with PermissionDenied and logs an audit entry.
    ⚬ Attempting to invoke a WriteRequiresApproval tool with approval_granted: false fails with ApprovalRequired and logs an audit entry.
4. Run cargo check, cargo clippy --all-targets, and cargo test before finishing, and fix all compiler warnings or test failures.


---

## 交給 Coding Agent 後的驗收清單

跑完之後，花 2 分鐘確認這三件事就代表底座非常健康：

1. **零依賴啟動測試**：執行 `cargo test`，確認 Happy Path、Rejection Path 與兩項權限防線測試全數通過。
2. **Simulator 實跑**：填好 `.env` 的 `LLM_API_KEY`（支援 OpenAI 或 Gemini OpenAI-compatible endpoint）後執行 `cargo run`，打開 `http://localhost:3000/dashboard` 測試雙手機模擬器與即時 Audit Trail。
3. **LINE 實體接入**：把 `LINE_CHANNEL_SECRET`、`LINE_CHANNEL_ACCESS_TOKEN` 填入 `.env`，用 `ngrok http 3000` 把 `https://<your-ngrok>/webhook/line` 貼到 LINE Developers 後台，傳一則訊息從 Console Log 抄下兩支手機的 `userId` 補進 `.env` 即可開演。

<ElicitationsGroup message="等這個 Rust 骨架跑起來，下一步可以這樣推進：">
  <Elicitation label="補上真實 rmcp 串接 Google Calendar / Sheets 的實作 Prompt" query="請幫我寫一份接續給 Coding Agent 的 Rust Prompt，將 src/tools/mcp_bridge.rs 真正接上官方 rmcp crate，透過 stdio 或 SSE 連接外部 MCP Server（例如 Google Calendar 與 Google Sheets）並整合進 ToolRegistry。"/>
  <Elicitation label="撰寫 5 分鐘打動老闆的 Demo 簡報腳本與 Q&A 防禦清單" query="我要用這個 Rust 版 LINE 派工 + Control Tower Dashboard 的系統向老闆做 5 分鐘 Demo，請幫我寫一份精準的展示話術腳本，以及老闆最可能問的 5 個刁鑽問題（如資安、成本、員工反彈、既有系統整合）與對應回答。"/>
</ElicitationsGroup>