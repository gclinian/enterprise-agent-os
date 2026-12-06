//! `TaskWorkflowEngine`: the durable task state machine.
//!
//! ```text
//!  Boss instruction ─► Dispatched ─► PrepRunning ─► AwaitingApproval ══╗  (suspended in
//!                                                                      ║   SQLite; no
//!                    ┌── approve ── Approved ─► Completed ◄════════════╣   in-memory
//!   Assignee taps ───┤                  └─────► Failed                 ║   state at all)
//!                    └── reject ─── Rejected ◄═════════════════════════╝
//! ```
//!
//! The pause for human approval is not a sleeping future: once the Approval Card is
//! sent the engine simply returns. The postback — seconds or days later, possibly
//! after a restart — reloads the `TaskContract` from the repository and continues.
//! Every transition is a compare-and-swap on the stored status, so a double-tapped
//! button or a redelivered webhook can never execute the approved actions twice.

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{json, Value};
use thiserror::Error;
use uuid::Uuid;

use super::personal_agent::{self, PersonalAgent};
use super::supervisor::{self, DispatchPlan, ReportContext, SupervisorAgent};
use super::{bullet_lines, AgentError};
use crate::channels::{
    ActionPreview, ApprovalCard, CompletionReportCard, MessagingChannel, OutboundCard,
};
use crate::core::audit::{action, status, AuditError, AuditEvent, AuditLogger};
use crate::core::db::{DbError, TaskRepository};
use crate::core::org::{OrgDirectory, OrgError};
use crate::core::schemas::{
    EmployeeProfile, EventPayload, InvalidTransition, NormalizedEvent, PostbackAction,
    TaskContract, TaskStatus,
};
use crate::llm::ModelRouter;
use crate::tools::{ToolExecutionContext, ToolRegistry};

pub const ENGINE_NAME: &str = "TaskWorkflowEngine";

/// Where an inbound event left its task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventOutcome {
    /// Prep finished; the Approval Card is with the assignee and execution is suspended.
    AwaitingApproval { task_id: String },
    /// Approved, every action executed, report delivered.
    Completed { task_id: String },
    /// The assignee declined; nothing was written.
    Rejected { task_id: String },
    /// The task could not be finished; the requester has been told why.
    Failed { task_id: String, reason: String },
}

#[derive(Debug, Error)]
pub enum WorkflowError {
    #[error("unknown sender `{0}` (not bound to any employee)")]
    UnknownSender(String),
    #[error("`{employee_id}` has role {role} and may not delegate tasks")]
    NotAuthorizedToDelegate {
        employee_id: String,
        role: &'static str,
    },
    #[error("the instruction could not be dispatched: {0}")]
    Dispatch(#[source] AgentError),
    #[error("voice message could not be processed: {0}")]
    Audio(String),
    #[error("task `{0}` does not exist")]
    TaskNotFound(String),
    #[error("`{sender_id}` is not the assignee of task `{task_id}`")]
    NotAssignee { task_id: String, sender_id: String },
    #[error("task `{task_id}` is {status}, not AwaitingApproval")]
    NotAwaitingApproval { task_id: String, status: TaskStatus },
    #[error("task `{task_id}` was changed by someone else at the same time")]
    ConcurrentUpdate { task_id: String },
    #[error("org directory is inconsistent: {0}")]
    Directory(String),
    #[error(transparent)]
    Transition(#[from] InvalidTransition),
    #[error(transparent)]
    Db(#[from] DbError),
    #[error(transparent)]
    Org(#[from] OrgError),
    #[error(transparent)]
    Audit(#[from] AuditError),
}

pub struct TaskWorkflowEngine {
    tasks: Arc<dyn TaskRepository>,
    audit: Arc<AuditLogger>,
    org: Arc<dyn OrgDirectory>,
    channel: Arc<dyn MessagingChannel>,
    router: Arc<ModelRouter>,
    tools: Arc<ToolRegistry>,
    supervisor: SupervisorAgent,
    personal_agent: PersonalAgent,
}

impl TaskWorkflowEngine {
    pub fn new(
        tasks: Arc<dyn TaskRepository>,
        audit: Arc<AuditLogger>,
        org: Arc<dyn OrgDirectory>,
        channel: Arc<dyn MessagingChannel>,
        router: Arc<ModelRouter>,
        tools: Arc<ToolRegistry>,
    ) -> Self {
        let supervisor = SupervisorAgent::new(Arc::clone(&router), Arc::clone(&org));
        let personal_agent =
            PersonalAgent::new(Arc::clone(&router), Arc::clone(&tools), Arc::clone(&audit));
        Self {
            tasks,
            audit,
            org,
            channel,
            router,
            tools,
            supervisor,
            personal_agent,
        }
    }

    /// Single entry point for every channel: LINE webhooks and the web simulator both
    /// end up here with the same `NormalizedEvent`.
    pub async fn handle_incoming_event(
        &self,
        event: NormalizedEvent,
    ) -> Result<EventOutcome, WorkflowError> {
        let NormalizedEvent {
            sender_channel_id,
            payload,
        } = event;

        // A channel id is only an identity claim; the Org Directory decides who it is.
        let Some(sender) = self.org.find_by_channel_user_id(&sender_channel_id).await? else {
            return self.refuse_unknown_sender(&sender_channel_id).await;
        };

        match payload {
            EventPayload::Text { text } => {
                self.ensure_can_delegate(&sender).await?;
                let task_id = Uuid::new_v4().to_string();
                self.handle_instruction(&sender, &text, &task_id, "text")
                    .await
            }
            EventPayload::Audio { message_id } => {
                // Checked before any audio is downloaded or transcribed.
                self.ensure_can_delegate(&sender).await?;
                let task_id = Uuid::new_v4().to_string();
                let transcript = self.transcribe(&sender, &message_id, &task_id).await?;
                self.handle_instruction(&sender, &transcript, &task_id, "audio")
                    .await
            }
            EventPayload::Postback {
                action,
                task_id,
                comment,
            } => {
                self.handle_postback(&sender, action, &task_id, comment)
                    .await
            }
        }
    }

    /// Call once at startup. Tasks that were mid-flight when the process died cannot be
    /// resumed safely (prep context is gone; approved writes may be half done), so they
    /// are closed as `Failed` and the requester is told. Tasks in `AwaitingApproval`
    /// are untouched — that state is durable by design.
    pub async fn recover_interrupted_tasks(&self) -> Result<usize, WorkflowError> {
        let interrupted = self
            .tasks
            .list_by_status(&[
                TaskStatus::Dispatched,
                TaskStatus::PrepRunning,
                TaskStatus::Approved,
            ])
            .await?;
        let count = interrupted.len();
        for mut task in interrupted {
            let interrupted_in = task.status;
            let reason = match interrupted_in {
                TaskStatus::Approved => {
                    "服務在執行已核准動作的途中重新啟動，部分動作可能已執行，請人工確認後重新交辦。"
                }
                _ => "服務在助理準備期間重新啟動，尚未執行任何寫入動作，請重新交辦。",
            };
            task.final_report = Some(reason.to_string());
            self.advance(&mut task, TaskStatus::Failed).await?;
            self.audit
                .record(
                    AuditEvent::new(
                        &task.task_id,
                        "system",
                        &task.requester_id,
                        ENGINE_NAME,
                        action::TASK_RECOVERED,
                    )
                    .status(status::ERROR)
                    .detail(
                        json!({ "interrupted_in": interrupted_in, "resolution": "marked Failed" }),
                    ),
                )
                .await?;
            if let Some(requester) = self.org.get_employee(&task.requester_id).await? {
                self.notify(
                    &requester,
                    &format!("⚠️ 任務「{}」已中止：{}", task.objective, reason),
                )
                .await;
            }
        }
        Ok(count)
    }

    // -----------------------------------------------------------------------
    // Instruction → dispatch → prep → approval request
    // -----------------------------------------------------------------------

    async fn handle_instruction(
        &self,
        requester: &EmployeeProfile,
        instruction: &str,
        task_id: &str,
        modality: &str,
    ) -> Result<EventOutcome, WorkflowError> {
        self.audit
            .record(
                AuditEvent::new(
                    task_id,
                    &requester.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::INSTRUCTION_RECEIVED,
                )
                .detail(json!({
                    "instruction": instruction,
                    "modality": modality,
                    "channel": self.channel.name(),
                })),
            )
            .await?;

        let DispatchPlan { task, assignee } = match self
            .supervisor
            .dispatch(requester, instruction, task_id)
            .await
        {
            Ok(plan) => plan,
            Err(error) => {
                self.audit
                    .record_best_effort(
                        AuditEvent::new(
                            task_id,
                            &requester.employee_id,
                            &requester.employee_id,
                            supervisor::AGENT_NAME,
                            action::DISPATCH_FAILED,
                        )
                        .status(status::ERROR)
                        .detail(json!({ "error": error.to_string() })),
                    )
                    .await;
                self.notify(requester, &error.user_message_zh()).await;
                return Err(WorkflowError::Dispatch(error));
            }
        };

        self.tasks.insert(&task).await?;
        self.audit
            .record(
                AuditEvent::new(
                    task_id,
                    &requester.employee_id,
                    &requester.employee_id,
                    supervisor::AGENT_NAME,
                    action::TASK_DISPATCHED,
                )
                .status(status::SUCCESS)
                .detail(json!({
                    "assignee_id": assignee.employee_id,
                    "assignee_name": assignee.name,
                    "objective": task.objective,
                    "status": task.status,
                })),
            )
            .await?;
        self.notify(
            requester,
            &format!(
                "已將任務派發給{}的助理，待對方確認細節後立即回報。",
                assignee.name
            ),
        )
        .await;

        self.run_prep(task, requester, &assignee).await
    }

    async fn run_prep(
        &self,
        mut task: TaskContract,
        requester: &EmployeeProfile,
        assignee: &EmployeeProfile,
    ) -> Result<EventOutcome, WorkflowError> {
        self.advance(&mut task, TaskStatus::PrepRunning).await?;
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    supervisor::AGENT_NAME,
                    action::AGENT_HANDOFF,
                )
                .status(status::SUCCESS)
                .detail(json!({
                    "from_agent": supervisor::AGENT_NAME,
                    "to_agent": format!("{}({})", personal_agent::AGENT_NAME, assignee.employee_id),
                    "allowed_tools": assignee.allowed_tools,
                    "approval_granted": false,
                })),
            )
            .await?;

        let outcome = match self
            .personal_agent
            .prepare(&task, assignee, requester)
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(task_id = %task.task_id, %error, "prep failed");
                return self
                    .fail_task(
                        task,
                        requester,
                        assignee,
                        "prep",
                        &error.user_message_zh(),
                        &error.to_string(),
                    )
                    .await;
            }
        };

        task.prep_findings = Some(outcome.prep_findings);
        task.proposed_actions = outcome.proposed_actions;
        self.advance(&mut task, TaskStatus::AwaitingApproval)
            .await?;
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    personal_agent::AGENT_NAME,
                    action::PREP_COMPLETED,
                )
                .status(status::SUCCESS)
                .detail(json!({
                    "turns_used": outcome.turns_used,
                    "prep_findings": task.prep_findings,
                    "proposed_actions": task.proposed_actions,
                })),
            )
            .await?;

        // From here the task is durable in `AwaitingApproval`. Sending the card is the
        // last thing this call does; the workflow resumes in `handle_postback`.
        let card = OutboundCard::Approval(ApprovalCard {
            task_id: task.task_id.clone(),
            requester_name: requester.name.clone(),
            objective: task.objective.clone(),
            prep_findings: task
                .prep_findings
                .as_deref()
                .map(bullet_lines)
                .unwrap_or_default(),
            proposed_actions: task
                .proposed_actions
                .iter()
                .map(|proposed| ActionPreview {
                    tool_name: proposed.tool_name.clone(),
                    summary: proposed.human_summary.clone(),
                })
                .collect(),
        });
        let delivered = self.deliver_card(assignee, &card).await;
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::APPROVAL_REQUESTED,
                )
                .status(if delivered {
                    status::SUCCESS
                } else {
                    status::ERROR
                })
                .detail(json!({
                    "approver_id": assignee.employee_id,
                    "pending_actions": task.proposed_actions.len(),
                    "card_delivered": delivered,
                })),
            )
            .await?;
        if !delivered {
            self.notify(
                requester,
                &format!(
                    "⚠️ 任務已準備完成，但核准卡片未能送達{}，請提醒對方或稍後再試。",
                    assignee.name
                ),
            )
            .await;
        }

        Ok(EventOutcome::AwaitingApproval {
            task_id: task.task_id,
        })
    }

    // -----------------------------------------------------------------------
    // Postback → resume
    // -----------------------------------------------------------------------

    async fn handle_postback(
        &self,
        sender: &EmployeeProfile,
        decision: PostbackAction,
        task_id: &str,
        comment: Option<String>,
    ) -> Result<EventOutcome, WorkflowError> {
        // Resume point: all state comes from the repository.
        let Some(task) = self.tasks.get(task_id).await? else {
            self.notify(sender, "找不到這項任務，可能已被移除。").await;
            return Err(WorkflowError::TaskNotFound(task_id.to_string()));
        };

        // Only the assignee may decide. Possessing a task id (or the card) is not enough.
        if task.assignee_id != sender.employee_id {
            self.audit
                .record_best_effort(
                    AuditEvent::new(
                        &task.task_id,
                        &sender.employee_id,
                        &task.requester_id,
                        ENGINE_NAME,
                        action::APPROVAL_DENIED,
                    )
                    .status(status::DENIED)
                    .detail(json!({
                        "attempted_decision": decision,
                        "reason": "sender is not the task assignee",
                        "assignee_id": task.assignee_id,
                    })),
                )
                .await;
            self.notify(sender, "您不是這項任務的指定負責人，無法核准或退回。")
                .await;
            return Err(WorkflowError::NotAssignee {
                task_id: task.task_id,
                sender_id: sender.employee_id.clone(),
            });
        }

        if task.status != TaskStatus::AwaitingApproval {
            return self.refuse_stale_decision(sender, &task).await;
        }

        let requester = self
            .org
            .get_employee(&task.requester_id)
            .await?
            .ok_or_else(|| {
                WorkflowError::Directory(format!(
                    "requester `{}` of task `{}` is no longer in the org directory",
                    task.requester_id, task.task_id
                ))
            })?;

        match decision {
            PostbackAction::Approve => self.approve(task, sender, &requester).await,
            PostbackAction::Reject => self.reject(task, sender, &requester, comment).await,
        }
    }

    async fn approve(
        &self,
        mut task: TaskContract,
        assignee: &EmployeeProfile,
        requester: &EmployeeProfile,
    ) -> Result<EventOutcome, WorkflowError> {
        // Claim the task. If two approvals race, exactly one wins this swap.
        if let Err(error) = self.advance(&mut task, TaskStatus::Approved).await {
            return self.claim_lost(assignee, &task.task_id, error).await;
        }
        let approval_audit = self
            .audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::HITL_APPROVED,
                )
                .status(status::SUCCESS)
                .detail(json!({
                    "approved_by": assignee.employee_id,
                    "approved_actions": task.proposed_actions,
                })),
            )
            .await;
        if let Err(error) = approval_audit {
            // No audit record of the approval means no writes.
            return self
                .fail_task(
                    task,
                    requester,
                    assignee,
                    "approval",
                    "系統無法記錄核准紀錄，已中止執行。",
                    &error.to_string(),
                )
                .await;
        }

        // The only place in the system where `approval_granted` is true: actor is the
        // assignee who approved, acting on behalf of the requester.
        let ctx = ToolExecutionContext {
            actor_id: assignee.employee_id.clone(),
            on_behalf_of_id: requester.employee_id.clone(),
            allowed_tools: assignee
                .allowed_tools
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            task_id: task.task_id.clone(),
            approval_granted: true,
            agent_name: ENGINE_NAME.to_string(),
        };

        let mut results: Vec<Value> = Vec::new();
        let mut failure: Option<String> = None;
        for proposed in &task.proposed_actions {
            let base = json!({
                "action_id": proposed.action_id,
                "tool_name": proposed.tool_name,
                "human_summary": proposed.human_summary,
            });
            match self
                .tools
                .execute(&ctx, &proposed.tool_name, proposed.arguments.clone())
                .await
            {
                Ok(result) => {
                    let mut entry = base;
                    entry["status"] = json!("success");
                    entry["result"] = result;
                    results.push(entry);
                }
                Err(error) => {
                    let mut entry = base;
                    entry["status"] = json!("error");
                    entry["error"] = json!(error.to_string());
                    results.push(entry);
                    // Later actions usually depend on earlier ones; stop here.
                    failure = Some(format!("{}：{}", proposed.human_summary, error));
                    break;
                }
            }
        }
        task.execution_results = results;

        if let Some(reason) = failure {
            return self
                .fail_task(task, requester, assignee, "execution", &reason, &reason)
                .await;
        }

        self.advance(&mut task, TaskStatus::Completed).await?;
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::TASK_COMPLETED,
                )
                .status(status::SUCCESS)
                .detail(json!({ "executed_actions": task.execution_results.len() })),
            )
            .await?;
        self.notify(
            assignee,
            &format!("✅ 已核准並執行完成，結果已回報{}。", requester.name),
        )
        .await;

        self.report_to_requester(&mut task, requester, assignee, None)
            .await?;
        Ok(EventOutcome::Completed {
            task_id: task.task_id,
        })
    }

    async fn reject(
        &self,
        mut task: TaskContract,
        assignee: &EmployeeProfile,
        requester: &EmployeeProfile,
        comment: Option<String>,
    ) -> Result<EventOutcome, WorkflowError> {
        if let Err(error) = self.advance(&mut task, TaskStatus::Rejected).await {
            return self.claim_lost(assignee, &task.task_id, error).await;
        }
        // No tool is touched on this path: the drafted actions are simply never run.
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::HITL_REJECTED,
                )
                .status(status::INFO)
                .detail(json!({
                    "rejected_by": assignee.employee_id,
                    "comment": comment,
                    "discarded_actions": task.proposed_actions,
                })),
            )
            .await?;
        self.notify(
            assignee,
            &format!(
                "已退回此任務，未執行任何寫入動作，並已通知{}。",
                requester.name
            ),
        )
        .await;

        self.report_to_requester(&mut task, requester, assignee, comment)
            .await?;
        Ok(EventOutcome::Rejected {
            task_id: task.task_id,
        })
    }

    /// Supervisor writes the executive summary; the Completion Card goes to the boss.
    async fn report_to_requester(
        &self,
        task: &mut TaskContract,
        requester: &EmployeeProfile,
        assignee: &EmployeeProfile,
        reject_comment: Option<String>,
    ) -> Result<(), WorkflowError> {
        let context = ReportContext {
            requester_name: requester.name.clone(),
            assignee_name: assignee.name.clone(),
            objective: task.objective.clone(),
            status: task.status,
            prep_findings: task.prep_findings.clone(),
            executed_actions: task.execution_results.clone(),
            reject_comment,
        };
        let (summary, summary_source) = match self.supervisor.synthesize_report(&context).await {
            Ok(summary) => (summary, "llm"),
            Err(error) => {
                // The work is already done; a model outage must not swallow the report.
                tracing::warn!(task_id = %task.task_id, %error, "report synthesis failed, using template");
                (SupervisorAgent::fallback_report(&context), "template")
            }
        };
        task.final_report = Some(summary.clone());
        self.persist(task).await?;

        let executed_actions = task
            .execution_results
            .iter()
            .filter(|entry| entry["status"] == "success")
            .map(describe_execution)
            .collect();
        let card = OutboundCard::CompletionReport(CompletionReportCard {
            task_id: task.task_id.clone(),
            assignee_name: assignee.name.clone(),
            status: task.status,
            objective: task.objective.clone(),
            summary,
            findings: task
                .prep_findings
                .as_deref()
                .map(bullet_lines)
                .unwrap_or_default(),
            executed_actions,
        });
        let delivered = self.deliver_card(requester, &card).await;
        self.audit
            .record(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    supervisor::AGENT_NAME,
                    action::REPORT_DELIVERED,
                )
                .status(if delivered {
                    status::SUCCESS
                } else {
                    status::ERROR
                })
                .detail(json!({
                    "recipient_id": requester.employee_id,
                    "final_status": task.status,
                    "summary_source": summary_source,
                    "card_delivered": delivered,
                })),
            )
            .await?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Guards and helpers
    // -----------------------------------------------------------------------

    async fn refuse_unknown_sender(
        &self,
        channel_user_id: &str,
    ) -> Result<EventOutcome, WorkflowError> {
        self.audit
            .record_best_effort(
                AuditEvent::new(
                    "",
                    channel_user_id,
                    channel_user_id,
                    ENGINE_NAME,
                    action::UNKNOWN_SENDER,
                )
                .status(status::DENIED)
                .detail(json!({ "channel": self.channel.name() })),
            )
            .await;
        // Telling people their own channel id is harmless and makes first-time setup
        // (binding a LINE account to an employee) a copy-paste job.
        let hint = format!(
            "您的帳號尚未綁定員工身分，無法使用本服務。\n請將以下 userId 提供給系統管理員：\n{channel_user_id}"
        );
        if let Err(error) = self.channel.send_text(channel_user_id, &hint).await {
            tracing::warn!(%error, "could not reply to unknown sender");
        }
        Err(WorkflowError::UnknownSender(channel_user_id.to_string()))
    }

    async fn ensure_can_delegate(&self, sender: &EmployeeProfile) -> Result<(), WorkflowError> {
        if sender.role.can_delegate() {
            return Ok(());
        }
        self.audit
            .record_best_effort(
                AuditEvent::new(
                    "",
                    &sender.employee_id,
                    &sender.employee_id,
                    ENGINE_NAME,
                    action::INSTRUCTION_REJECTED,
                )
                .status(status::DENIED)
                .detail(json!({ "reason": "role may not delegate tasks", "role": sender.role })),
            )
            .await;
        self.notify(
            sender,
            "目前僅開放主管透過此頻道交辦任務。若您有待核准的任務，請直接點選核准卡片上的按鈕。",
        )
        .await;
        Err(WorkflowError::NotAuthorizedToDelegate {
            employee_id: sender.employee_id.clone(),
            role: sender.role.as_str(),
        })
    }

    async fn transcribe(
        &self,
        sender: &EmployeeProfile,
        message_id: &str,
        task_id: &str,
    ) -> Result<String, WorkflowError> {
        let audio = match self.channel.download_audio(message_id).await {
            Ok(audio) => audio,
            Err(error) => {
                self.notify(sender, "無法取得語音內容，請再傳一次或改用文字。")
                    .await;
                return Err(WorkflowError::Audio(error.to_string()));
            }
        };
        let audio_bytes = audio.len();
        let transcript = match self
            .router
            .transcribe(audio, &format!("{message_id}.m4a"))
            .await
        {
            Ok(transcript) if !transcript.trim().is_empty() => transcript.trim().to_string(),
            Ok(_) => {
                self.notify(sender, "語音內容無法辨識，請再說一次或改用文字。")
                    .await;
                return Err(WorkflowError::Audio("empty transcript".to_string()));
            }
            Err(error) => {
                self.notify(sender, "語音辨識暫時無法使用，請改用文字交辦。")
                    .await;
                return Err(WorkflowError::Audio(error.to_string()));
            }
        };
        self.audit
            .record(
                AuditEvent::new(
                    task_id,
                    &sender.employee_id,
                    &sender.employee_id,
                    ENGINE_NAME,
                    action::AUDIO_TRANSCRIBED,
                )
                .status(status::SUCCESS)
                .detail(json!({
                    "message_id": message_id,
                    "audio_bytes": audio_bytes,
                    "stt_model": self.router.stt_model(),
                    "transcript": transcript,
                })),
            )
            .await?;
        self.notify(sender, &format!("🎤 語音辨識：「{transcript}」"))
            .await;
        Ok(transcript)
    }

    async fn refuse_stale_decision(
        &self,
        sender: &EmployeeProfile,
        task: &TaskContract,
    ) -> Result<EventOutcome, WorkflowError> {
        self.notify(
            sender,
            &format!(
                "這項任務目前為「{}」，無法再次核准或退回。",
                task.status.label_zh()
            ),
        )
        .await;
        Err(WorkflowError::NotAwaitingApproval {
            task_id: task.task_id.clone(),
            status: task.status,
        })
    }

    /// Another decision won the compare-and-swap between our read and our write.
    async fn claim_lost(
        &self,
        sender: &EmployeeProfile,
        task_id: &str,
        error: WorkflowError,
    ) -> Result<EventOutcome, WorkflowError> {
        if !matches!(error, WorkflowError::ConcurrentUpdate { .. }) {
            return Err(error);
        }
        match self.tasks.get(task_id).await? {
            Some(current) => self.refuse_stale_decision(sender, &current).await,
            None => Err(WorkflowError::TaskNotFound(task_id.to_string())),
        }
    }

    /// Close a task as `Failed`, keep whatever partial results exist, tell both parties.
    async fn fail_task(
        &self,
        mut task: TaskContract,
        requester: &EmployeeProfile,
        assignee: &EmployeeProfile,
        stage: &str,
        user_reason: &str,
        internal_reason: &str,
    ) -> Result<EventOutcome, WorkflowError> {
        task.final_report = Some(format!("任務未能完成：{user_reason}"));
        self.advance(&mut task, TaskStatus::Failed).await?;
        self.audit
            .record_best_effort(
                AuditEvent::new(
                    &task.task_id,
                    &assignee.employee_id,
                    &requester.employee_id,
                    ENGINE_NAME,
                    action::TASK_FAILED,
                )
                .status(status::ERROR)
                .detail(json!({ "stage": stage, "error": internal_reason })),
            )
            .await;
        self.notify(
            requester,
            &format!("⚠️ 任務「{}」未能完成：{}", task.objective, user_reason),
        )
        .await;
        if stage != "prep" {
            self.notify(
                assignee,
                &format!(
                    "⚠️ 已核准的動作未能全部執行，已通知{}：{}",
                    requester.name, user_reason
                ),
            )
            .await;
        }
        Ok(EventOutcome::Failed {
            task_id: task.task_id,
            reason: internal_reason.to_string(),
        })
    }

    /// Validate the edge in memory, then compare-and-swap it into the repository.
    async fn advance(
        &self,
        task: &mut TaskContract,
        next: TaskStatus,
    ) -> Result<(), WorkflowError> {
        let previous = task.transition(next)?;
        if self.tasks.update_if_status(task, previous).await? {
            tracing::info!(task_id = %task.task_id, from = %previous, to = %next, "task transition");
            Ok(())
        } else {
            Err(WorkflowError::ConcurrentUpdate {
                task_id: task.task_id.clone(),
            })
        }
    }

    /// Save non-status fields without changing state.
    async fn persist(&self, task: &mut TaskContract) -> Result<(), WorkflowError> {
        task.updated_at = chrono::Utc::now();
        if self.tasks.update_if_status(task, task.status).await? {
            Ok(())
        } else {
            Err(WorkflowError::ConcurrentUpdate {
                task_id: task.task_id.clone(),
            })
        }
    }

    /// Notifications are best effort: the state machine and the audit trail are the
    /// source of truth, and a flaky push API must not roll back a finished transition.
    async fn notify(&self, employee: &EmployeeProfile, text: &str) {
        if let Err(error) = self.channel.send_text(&employee.line_user_id, text).await {
            tracing::error!(recipient = %employee.employee_id, %error, "failed to deliver text message");
        }
    }

    async fn deliver_card(&self, employee: &EmployeeProfile, card: &OutboundCard) -> bool {
        match self
            .channel
            .send_flex_card(&employee.line_user_id, card)
            .await
        {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(
                    recipient = %employee.employee_id,
                    task_id = %card.task_id(),
                    %error,
                    "failed to deliver card"
                );
                false
            }
        }
    }
}

/// One line per executed action for the Completion Card, e.g.
/// "建立會議「…」（已建立會議…，會議編號 MTG-1001）".
fn describe_execution(entry: &Value) -> String {
    let summary = entry["human_summary"]
        .as_str()
        .or_else(|| entry["tool_name"].as_str())
        .unwrap_or("已執行動作");
    let result = &entry["result"];
    let reference = ["meeting_id", "draft_id", "id"]
        .iter()
        .find_map(|key| result[*key].as_str());
    match reference {
        Some(reference) => format!("{summary}〔{reference}〕"),
        None => summary.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_lines_include_a_reference_when_available() {
        let with_meeting = json!({
            "human_summary": "建立會議「Q3 報價確認」",
            "tool_name": "create_calendar_meeting",
            "status": "success",
            "result": { "meeting_id": "MTG-1001" }
        });
        assert_eq!(
            describe_execution(&with_meeting),
            "建立會議「Q3 報價確認」〔MTG-1001〕"
        );
        let bare = json!({ "tool_name": "some_tool", "result": {} });
        assert_eq!(describe_execution(&bare), "some_tool");
    }
}
