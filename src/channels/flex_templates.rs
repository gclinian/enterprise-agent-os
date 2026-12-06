//! LINE Flex Message builders: how the LINE adapter renders the core's semantic cards
//! (the Approval Card pushed to the assignee and the Completion Report Card pushed
//! back to the requester). Another platform gets its own renderer next to its adapter.
//!
//! Output is the `contents` of a `flex` message (one `bubble`). LINE rejects a bubble
//! with empty text nodes or oversized payloads, so every string is clipped and given a
//! non-empty fallback here.

use serde_json::{json, Value};

use crate::core::messaging::{ApprovalCard, CompletionReportCard, OutboundCard};
use crate::core::schemas::{decision_data, ApprovalDecision, TaskStatus};

pub const APPROVAL_BADGE: &str = "主管交辦任務 • 待核准";
pub const REPORT_BADGE: &str = "任務結案回報";
pub const APPROVE_LABEL: &str = ApprovalDecision::Approve.label_zh();
pub const REJECT_LABEL: &str = ApprovalDecision::Reject.label_zh();

const LINE_GREEN: &str = "#06C755";
const NEUTRAL_BUTTON: &str = "#E5E7EB";
const MUTED: &str = "#6B7280";
const FAINT: &str = "#9CA3AF";

const MAX_ITEMS: usize = 8;
const MAX_ITEM_CHARS: usize = 240;
const MAX_OBJECTIVE_CHARS: usize = 400;
const MAX_SUMMARY_CHARS: usize = 600;
const EMPTY_PLACEHOLDER: &str = "（無）";

/// Render any outbound card as a LINE Flex bubble.
pub fn render(card: &OutboundCard) -> Value {
    match card {
        OutboundCard::Approval(card) => approval_card(card),
        OutboundCard::CompletionReport(card) => completion_report_card(card),
    }
}

/// Clip to `max_chars` (by character, never splitting a code point) and guarantee a
/// non-empty result, since LINE refuses empty text components.
fn clip(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return EMPTY_PLACEHOLDER.to_string();
    }
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let mut clipped: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    clipped.push('…');
    clipped
}

fn section_label(text: &str) -> Value {
    json!({ "type": "text", "text": text, "size": "xs", "color": MUTED, "weight": "bold", "margin": "md" })
}

fn separator() -> Value {
    json!({ "type": "separator", "margin": "md" })
}

fn bullet_row(text: &str, bullet_color: &str) -> Value {
    json!({
        "type": "box",
        "layout": "baseline",
        "spacing": "sm",
        "contents": [
            { "type": "text", "text": "•", "flex": 0, "size": "sm", "color": bullet_color },
            { "type": "text", "text": clip(text, MAX_ITEM_CHARS), "flex": 1, "size": "sm", "wrap": true }
        ]
    })
}

fn bullet_list(items: &[String], bullet_color: &str, empty_text: &str) -> Value {
    let mut rows: Vec<Value> = items
        .iter()
        .filter(|item| !item.trim().is_empty())
        .take(MAX_ITEMS)
        .map(|item| bullet_row(item, bullet_color))
        .collect();
    if items.len() > MAX_ITEMS {
        rows.push(json!({
            "type": "text",
            "text": format!("…另有 {} 項", items.len() - MAX_ITEMS),
            "size": "xs",
            "color": FAINT
        }));
    }
    if rows.is_empty() {
        rows.push(json!({ "type": "text", "text": empty_text, "size": "sm", "color": FAINT, "wrap": true }));
    }
    json!({ "type": "box", "layout": "vertical", "spacing": "sm", "contents": rows })
}

fn header(badge: &str, subtitle: &str, background: &str) -> Value {
    json!({
        "type": "box",
        "layout": "vertical",
        "backgroundColor": background,
        "paddingAll": "16px",
        "contents": [
            { "type": "text", "text": badge, "color": "#FFFFFF", "weight": "bold", "size": "sm" },
            { "type": "text", "text": clip(subtitle, 60), "color": "#E5E7EB", "size": "xs", "margin": "sm" }
        ]
    })
}

fn postback_button(
    label: &str,
    decision: ApprovalDecision,
    task_id: &str,
    style: &str,
    color: &str,
) -> Value {
    json!({
        "type": "button",
        "style": style,
        "color": color,
        "height": "sm",
        "action": {
            "type": "postback",
            "label": label,
            "data": decision_data(decision, task_id),
            "displayText": label
        }
    })
}

fn task_id_footnote(task_id: &str) -> Value {
    json!({
        "type": "text",
        "text": format!("Task / Audit ID: {task_id}"),
        "size": "xxs",
        "color": FAINT,
        "align": "center",
        "margin": "sm",
        "wrap": true
    })
}

/// Card 1 — pushed to the assignee; execution stays suspended until a button is tapped.
pub fn approval_card(card: &ApprovalCard) -> Value {
    let action_rows: Vec<Value> = if card.proposed_actions.is_empty() {
        vec![json!({
            "type": "text",
            "text": "本次無需執行寫入動作，核准後將直接回報。",
            "size": "sm",
            "color": MUTED,
            "wrap": true
        })]
    } else {
        card.proposed_actions
            .iter()
            .take(MAX_ITEMS)
            .flat_map(|action| {
                [
                    json!({ "type": "text", "text": clip(&action.summary, MAX_ITEM_CHARS), "size": "sm", "weight": "bold", "wrap": true }),
                    json!({ "type": "text", "text": clip(&action.tool_name, 80), "size": "xxs", "color": MUTED }),
                ]
            })
            .collect()
    };

    json!({
        "type": "bubble",
        "size": "mega",
        "header": header(APPROVAL_BADGE, &format!("交辦人：{}", card.requester_name), "#1D4ED8"),
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "sm",
            "contents": [
                { "type": "text", "text": "任務目標", "size": "xs", "color": MUTED, "weight": "bold" },
                { "type": "text", "text": clip(&card.objective, MAX_OBJECTIVE_CHARS), "size": "md", "weight": "bold", "wrap": true },
                separator(),
                section_label("助理準備摘要"),
                bullet_list(&card.prep_findings, "#2563EB", "（助理未提供準備摘要）"),
                separator(),
                section_label("待核准的寫入動作"),
                {
                    "type": "box",
                    "layout": "vertical",
                    "backgroundColor": "#F3F4F6",
                    "cornerRadius": "8px",
                    "paddingAll": "12px",
                    "spacing": "sm",
                    "contents": action_rows
                }
            ]
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "spacing": "sm",
            "contents": [
                postback_button(APPROVE_LABEL, ApprovalDecision::Approve, &card.task_id, "primary", LINE_GREEN),
                postback_button(REJECT_LABEL, ApprovalDecision::Reject, &card.task_id, "secondary", NEUTRAL_BUTTON),
                task_id_footnote(&card.task_id)
            ]
        }
    })
}

fn status_colors(status: TaskStatus) -> (&'static str, &'static str) {
    // (header background, status text colour)
    match status {
        TaskStatus::Completed => ("#047857", "#047857"),
        TaskStatus::Rejected => ("#4B5563", "#B45309"),
        TaskStatus::Failed => ("#B91C1C", "#B91C1C"),
        _ => ("#1D4ED8", "#1D4ED8"),
    }
}

/// Card 2 — the executive summary pushed back to the requester when the task closes.
pub fn completion_report_card(card: &CompletionReportCard) -> Value {
    let (header_color, status_color) = status_colors(card.status);
    let executed_empty_text = match card.status {
        TaskStatus::Rejected => "已退回：未執行任何寫入動作",
        _ => "未執行寫入動作",
    };

    json!({
        "type": "bubble",
        "size": "mega",
        "header": header(REPORT_BADGE, &format!("負責人：{}", card.assignee_name), header_color),
        "body": {
            "type": "box",
            "layout": "vertical",
            "spacing": "sm",
            "contents": [
                {
                    "type": "box",
                    "layout": "baseline",
                    "spacing": "sm",
                    "contents": [
                        { "type": "text", "text": "狀態", "flex": 0, "size": "xs", "color": MUTED, "weight": "bold" },
                        { "type": "text", "text": card.status.label_zh(), "flex": 1, "size": "sm", "weight": "bold", "color": status_color }
                    ]
                },
                { "type": "text", "text": clip(&card.objective, MAX_OBJECTIVE_CHARS), "size": "md", "weight": "bold", "wrap": true, "margin": "sm" },
                separator(),
                section_label("摘要"),
                { "type": "text", "text": clip(&card.summary, MAX_SUMMARY_CHARS), "size": "sm", "wrap": true },
                separator(),
                section_label("關鍵發現"),
                bullet_list(&card.findings, "#2563EB", "（無）"),
                separator(),
                section_label("已執行動作"),
                bullet_list(&card.executed_actions, LINE_GREEN, executed_empty_text)
            ]
        },
        "footer": {
            "type": "box",
            "layout": "vertical",
            "contents": [ task_id_footnote(&card.task_id) ]
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::base::ActionPreview;

    fn sample_approval() -> ApprovalCard {
        ApprovalCard {
            task_id: "3f2b-task".into(),
            requester_name: "陳總經理".into(),
            objective: "與大安科技李副總確認 Q3 報價並安排下週會議".into(),
            prep_findings: vec![
                "大安科技 Q3 報價 120萬，聯絡人李副總".into(),
                "下週三 14:00-15:00 有空檔".into(),
            ],
            proposed_actions: vec![ActionPreview {
                tool_name: "create_calendar_meeting".into(),
                summary: "建立會議「Q3 報價確認」（下週三 14:00-15:00）".into(),
            }],
        }
    }

    /// Every text node in the tree, depth first.
    fn collect_texts(node: &Value, out: &mut Vec<String>) {
        match node {
            Value::Object(map) => {
                if map.get("type").and_then(Value::as_str) == Some("text") {
                    out.push(
                        map.get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                    );
                }
                map.values().for_each(|v| collect_texts(v, out));
            }
            Value::Array(items) => items.iter().for_each(|v| collect_texts(v, out)),
            _ => {}
        }
    }

    #[test]
    fn approval_card_has_badge_content_and_both_postback_buttons() {
        let bubble = approval_card(&sample_approval());
        assert_eq!(bubble["type"], "bubble");
        assert_eq!(bubble["header"]["contents"][0]["text"], APPROVAL_BADGE);

        let mut texts = Vec::new();
        collect_texts(&bubble, &mut texts);
        assert!(texts
            .iter()
            .any(|t| t.contains("與大安科技李副總確認 Q3 報價")));
        assert!(texts.iter().any(|t| t.contains("120萬")));
        assert!(texts.iter().any(|t| t.contains("建立會議")));
        assert!(
            texts.iter().all(|t| !t.is_empty()),
            "LINE rejects empty text nodes"
        );

        let buttons = bubble["footer"]["contents"].as_array().expect("footer");
        let approve = &buttons[0];
        assert_eq!(approve["style"], "primary");
        assert_eq!(approve["color"], LINE_GREEN);
        assert_eq!(approve["action"]["type"], "postback");
        assert_eq!(approve["action"]["label"], "核准並回報老闆");
        assert_eq!(
            approve["action"]["data"],
            "action=approve&task_id=3f2b-task"
        );
        let reject = &buttons[1];
        assert_eq!(reject["style"], "secondary");
        assert_eq!(reject["action"]["label"], "退回 / 取消");
        assert_eq!(reject["action"]["data"], "action=reject&task_id=3f2b-task");
    }

    #[test]
    fn empty_and_oversized_content_is_made_safe_for_line() {
        let card = ApprovalCard {
            task_id: "t".into(),
            requester_name: "".into(),
            objective: "很長".repeat(1000),
            prep_findings: (0..20).map(|i| format!("發現 {i}")).collect(),
            proposed_actions: vec![],
        };
        let bubble = approval_card(&card);
        let mut texts = Vec::new();
        collect_texts(&bubble, &mut texts);
        assert!(texts.iter().all(|t| !t.is_empty()));
        assert!(texts.iter().all(|t| t.chars().count() <= MAX_SUMMARY_CHARS));
        assert!(texts.iter().any(|t| t == "…另有 12 項"));
        assert!(texts.iter().any(|t| t.contains("無需執行寫入動作")));
        // Stays far below LINE's bubble size limit.
        assert!(bubble.to_string().len() < 10_000);
    }

    #[test]
    fn completion_card_reflects_status() {
        let mut card = CompletionReportCard {
            task_id: "3f2b-task".into(),
            assignee_name: "王小明".into(),
            status: TaskStatus::Completed,
            objective: "確認報價".into(),
            summary: "王小明已完成任務。".into(),
            findings: vec!["報價 120萬".into()],
            executed_actions: vec!["建立會議 MTG-1001".into()],
        };
        let bubble = completion_report_card(&card);
        assert_eq!(bubble["header"]["contents"][0]["text"], REPORT_BADGE);
        let mut texts = Vec::new();
        collect_texts(&bubble, &mut texts);
        for expected in [
            "負責人：王小明",
            "已完成",
            "王小明已完成任務。",
            "建立會議 MTG-1001",
            "Task / Audit ID: 3f2b-task",
        ] {
            assert!(texts.iter().any(|t| t == expected), "missing `{expected}`");
        }
        assert!(bubble.get("footer").is_some());

        card.status = TaskStatus::Rejected;
        card.executed_actions.clear();
        let bubble = completion_report_card(&card);
        let mut texts = Vec::new();
        collect_texts(&bubble, &mut texts);
        assert!(texts.iter().any(|t| t == "已退回"));
        assert!(texts.iter().any(|t| t == "已退回：未執行任何寫入動作"));
    }
}
