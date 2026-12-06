# enterprise-agent-os

企業多代理系統（Multi-Agent）MVP，以 Rust 撰寫。老闆在 **LINE** 用一句話（文字或語音）交辦任務，
系統自動派工、準備、等下屬核准、執行、回報：

```text
老闆 (LINE)                Supervisor Agent            下屬的 Personal Agent              下屬 (LINE)
   │ 「請小明跟大安科技確認   │                              │                                 │
   │   Q3 報價並約下週開會」  │                              │                                 │
   ├────────────────────────►│ 解析意圖、查 Org Directory    │                                 │
   │◄── 已派發給王小明的助理 ─┤── TaskContract ─────────────►│ 唯讀準備：查 CRM、查行事曆       │
   │                         │                              │ 草擬寫入動作（建立會議）         │
   │                         │                              ├── Flex 核准卡 ─────────────────►│
   │                         │                              │   ══ 任務暫停，狀態存在 SQLite ══ │
   │                         │                              │◄──────────── 點「核准並回報老闆」┤
   │                         │                              │ 通過 ToolRegistry 執行寫入       │
   │◄── Flex 結案回報卡 ──────┤◄──── 執行結果 ───────────────┤                                 │
```

核心保證（由程式碼強制，不靠 prompt）：

- **權限隔離**：Agent 只能用該員工 `allowed_tools` 內的工具，越權呼叫回 `PermissionDenied` 並寫入稽核。
- **HITL 閘門**：寫入型工具（`WriteRequiresApproval`）在本人核准前一律被擋（`ApprovalRequired`）。
- **完整稽核**：每次交辦、Agent 交接、工具呼叫、權限檢查、核准／退回都寫進 append-only 的 `audit_logs`
  （含 `actor_id` 與 `on_behalf_of_id`；資料庫 trigger 禁止 UPDATE／DELETE）。
- **Durable 暫停**：等待核准期間沒有任何記憶體狀態，重啟後點核准照樣續跑；重複點擊只會執行一次。

## 快速開始（Simulator Mode，一行指令）

```bash
cargo run
```

打開 <http://127.0.0.1:3000/dashboard>。不需要任何設定、API key 或 LINE 帳號。

- **雙手機模擬器**分頁：在「老闆」手機點快捷指令（或自行輸入），「下屬」手機會收到核准卡，
  點 **核准並回報老闆** 或 **退回 / 取消**。走的是與真實 LINE 完全相同的
  `TaskWorkflowEngine` + `ToolRegistry` + SQLite 流程。
- **戰情室**分頁：組織名冊與工具權限、任務管線狀態、即時稽核軌跡。
- 把下屬手機切到「林美玲」再交辦一個需要 CRM 的任務，可以看到 `PERMISSION_DENIED`（法務沒有 CRM 權限）。

沒有設定 `LLM_API_KEY` 時會使用內建的**離線示範 LLM**（規則式腳本，只認得內建的示範資料，
Dashboard 上方會顯示 `LLM: offline demo`）。要接真實模型：

```bash
cp .env.example .env      # 填入 LLM_API_KEY（OpenAI，或任何 OpenAI 相容端點，如 Gemini / LiteLLM / OpenRouter）
cargo run
```

模型分層以環境變數設定：`SUPERVISOR_MODEL`（意圖解析與結案摘要）、`STAFF_MODEL`（Personal Agent 的工具迴圈）、
`STT_MODEL`（語音轉文字）。所有設定見 [`.env.example`](.env.example)。

## 接上真實 LINE（雙手機實機 Demo）

1. 到 [LINE Developers Console](https://developers.line.biz/console/) 建立 Messaging API channel，
   取得 **Channel secret** 與 **Channel access token (long-lived)**，填入 `.env`：
   ```env
   LINE_CHANNEL_SECRET=...
   LINE_CHANNEL_ACCESS_TOKEN=...
   ```
2. 啟動服務並開一條公開通道：
   ```bash
   cargo run
   ngrok http 3000
   ```
3. 在 Console 的 Messaging API 設定把 Webhook URL 設為 `https://<your-ngrok-host>/webhook/line`，
   開啟 **Use webhook**，按 **Verify**（應回 200）。建議關閉官方帳號的自動回覆訊息。
4. 兩支手機都把 bot 加為好友，各傳一則訊息。伺服器 log 會印出 `user_id=U...`，bot 也會把該 userId 回覆給傳訊者。
   把兩個 userId 填進 `.env` 後重啟：
   ```env
   BOSS_LINE_USER_ID=Uxxxxxxxx...        # 老闆的手機
   STAFF_MING_LINE_USER_ID=Uyyyyyyyy...  # 下屬（王小明）的手機
   ```
5. 老闆手機傳：「請小明跟大安科技的李副總確認 Q3 報價，並約下週開會」（也可以用語音訊息）。
   下屬手機收到核准卡，點核准後老闆收到結案回報卡。Dashboard 會即時鏡像整段對話與稽核軌跡。

注意事項：

- 語音訊息需要真實的 STT 端點；若聊天端點不提供 `/audio/transcriptions`，另外設定 `STT_BASE_URL` / `STT_API_KEY`。
- LINE 模式下，模擬器的**輸入**端點（`/api/simulator/*`，可扮演任何員工）預設關閉，Dashboard 只做鏡像；
  排練時可設 `SIMULATOR_INPUT=on` 強制開啟。
- Dashboard 與 `/api/*` 沒有登入機制。ngrok 會把它們一起公開，網址請只給參與 Demo 的人；正式環境需放在 SSO／內網之後。

## 測試

```bash
cargo test                    # 不需資料庫、網路或任何 key
cargo clippy --all-targets
```

`tests/end_to_end.rs` 使用決定性的 `MockLlmClient`、記憶體 channel 與 `sqlite::memory:`，涵蓋：

| 情境 | 驗證重點 |
|------|----------|
| Happy path | 老闆文字 → 派發 → 唯讀查 CRM／行事曆 → `AwaitingApproval` + 核准卡 → 核准 → 寫入工具執行並建立會議 → 老闆收到回報 → 稽核軌跡順序與 `actor_id`／`on_behalf_of_id` |
| Rejection path | 退回後寫入工具**從未**執行、狀態 `Rejected`、老闆收到通知 |
| 權限防線 | `emp_lin` 呼叫 `query_crm_quotes` → `PermissionDenied` + 稽核 |
| HITL 防線 | 未核准呼叫寫入工具 → `ApprovalRequired` + 稽核；模型在準備階段硬要寫入也會被擋 |
| 身分與併發 | 只有被指派者能核准；兩個核准同時到達只執行一次 |
| Durability | 重啟（換一個全新的 engine，同一個 DB 檔）後核准仍可續跑；中斷在半途的任務於啟動時結案 |
| 語音、模型失常 | 語音轉文字後派發；ReAct 迴圈上限 5 回合；摘要模型掛掉時仍以範本回報 |
| HTTP | Dashboard、模擬器 API、LINE webhook 簽章驗證（HMAC-SHA256） |

## 架構

Hexagonal（Ports & Adapters）。`agents::TaskWorkflowEngine` 與兩個 Agent 只依賴左欄的 trait：

| Port (trait) | 目前的 Adapter | 之後可換成 |
|--------------|----------------|------------|
| `channels::MessagingChannel` | `LineChannelAdapter`、`InMemorySimulatorChannel` | Slack、Teams |
| `core::db::TaskRepository` / `AuditRepository` | `SqliteTaskRepository` / `SqliteAuditRepository` | Postgres |
| `core::org::OrgDirectory` | `YamlOrgDirectory` | Okta / Entra ID + OpenFGA |
| `tools::ToolProvider` | `LocalMockToolProvider` | `McpToolProvider`（`rmcp`） |
| `llm::LlmClient` | `OpenAiCompatibleClient`、`OfflineDemoLlmClient` | 任何供應商 |

```text
src/
├── main.rs            進入點：讀設定、挑 adapter、啟動 Axum（graceful shutdown）
├── lib.rs             組裝根（build_state / build_app），供 main 與整合測試共用
├── config.rs          AppConfig（環境變數）      error.rs   AppError → JSON 回應
├── core/              schemas（領域模型與狀態機）、db（repository ports + SQLite）、org、audit
├── llm/               client（LlmClient + OpenAI 相容）、router（模型分層）、offline（離線示範）
├── channels/          base（port + 模擬器）、line（驗簽／push／下載語音）、flex_templates
├── tools/             base（ToolRegistry 三道防線）、mock_enterprise、mcp_bridge
├── agents/            supervisor、personal_agent（ReAct 唯讀準備）、workflow（durable 狀態機）
└── web/               HTTP handlers 與內嵌的 dashboard.html（include_str!，零建置步驟）
```

任務狀態機（每次轉移都是對資料庫狀態欄位的 compare-and-swap）：

```text
Dispatched → PrepRunning → AwaitingApproval ─ approve → Approved → Completed
     └────────────┴──→ Failed          └────── reject  → Rejected      └──→ Failed
```

## 擴充指南

### Mock 工具 → 真實 MCP Server（`rmcp`）

`src/tools/mcp_bridge.rs` 已包含完整的轉接邏輯（MCP tool → `ToolDefinition`、風險分級、命名空間、結果解碼）與測試，
只缺一個以 `rmcp` 實作的 `McpSession`。步驟（細節與程式碼草稿在該檔案開頭的文件註解）：

1. `Cargo.toml` 加入 `rmcp`（client + 所需 transport feature）。
2. 用 `rmcp` client 實作 `McpSession` 的兩個方法：`list_tools` 與 `call_tool`（對應 `CallToolRequestParam`）。
3. 在 `main.rs` 的 `tool_providers` 加上 `McpToolProvider::new(config, session)`。
4. 在 Org Directory 把新工具名稱（如 `gcal__create_event`）加入對應員工的 `allowed_tools`。

風險分級由我方的 `RiskPolicy` 決定，**未明確列為唯讀的工具一律視為 `WriteRequiresApproval`**。
Agent 與 workflow 不需要任何修改。

### SQLite → Postgres

1. `Cargo.toml` 的 `sqlx` features 加上 `postgres`。
2. 仿照 `SqliteTaskRepository` / `SqliteAuditRepository`，以 `PgPool` 實作 `TaskRepository` / `AuditRepository`
   （SQL 幾乎相同：`?` 改 `$n`、時間欄位改 `TIMESTAMPTZ`、JSON 欄位改 `JSONB`、
   append-only trigger 改為對應用程式角色 `REVOKE UPDATE, DELETE`）。
3. 在 `lib.rs::build_state` 換掉兩行建構式。`update_if_status` 的 compare-and-swap 語意要保留。

### LINE → Slack / Teams、YAML → Okta / OpenFGA

- 新 channel：實作 `MessagingChannel`。Engine 傳的是語意卡片（`OutboundCard`），各 adapter 自行渲染
  （LINE Flex、Slack Block Kit、Teams Adaptive Card），並把平台事件轉成 `NormalizedEvent`。
- 新 directory：實作 `OrgDirectory`（身分對應、姓名解析、匯報線），`allowed_tools` 可改由 OpenFGA 查詢。

## 與 SPEC 的差異與已知限制

- 新增 `src/lib.rs`（整合測試需要 library crate，同時作為組裝根）與 `src/llm/offline.rs`（讓無 key 的 `cargo run` 可完整示範）。
- `MessagingChannel::send_flex_card` 接收語意卡片 `OutboundCard` 而非原始 Flex JSON，Flex 的產生留在 LINE adapter 這一側。
- `ToolExecutionContext` 多一個 `agent_name` 欄位（寫入稽核紀錄用）。
- Supervisor 只允許交辦給匯報線內的下屬；LLM 給出的對象必須能在 Org Directory 解析。
- LINE 模式下模擬器輸入預設關閉（見上）。
- `McpToolProvider::connect` 目前回傳錯誤（未內建 `rmcp` transport）；`serde_yaml` 0.9 上游已停止維護但仍可用。
- LLM 與 LINE 的 HTTP 呼叫沒有自動重試；LINE push 失敗會記錄於 log 與稽核，但不會重送。
- 服務若在「準備中」或「執行已核准動作中」被中斷，重啟時該任務會標記為 `Failed` 並通知交辦人（不自動重跑寫入動作）。
