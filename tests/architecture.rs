//! Architecture fitness tests: the dependency rule, enforced.
//!
//! The agents and the domain core must stay ignorant of every messaging platform. They
//! speak to people through `core::messaging::MessageGateway`, at opaque
//! `ChannelAddress`es, with semantic cards. These tests read the source and fail when
//! that boundary is crossed, so "we will keep it decoupled" does not depend on
//! reviewers noticing an import.
//!
//! Only production code is inspected: comments and `#[cfg(test)]` modules may name
//! platforms freely (as examples, or as test fixtures).

use std::fs;
use std::path::{Path, PathBuf};

/// Layers that must not know any channel exists.
const CHANNEL_FREE_LAYERS: &[&str] = &["src/core", "src/agents", "src/llm", "src/tools"];

/// Things that only the channel layer (or the HTTP layer above it) may mention.
const FORBIDDEN_IN_CHANNEL_FREE_LAYERS: &[(&str, &str)] = &[
    // The dependency rule itself: inner layers never import outer ones.
    (
        "crate::channels",
        "inner layers must not import the channel layer",
    ),
    (
        "channels::",
        "inner layers must not import the channel layer",
    ),
    ("crate::web", "inner layers must not import the HTTP layer"),
    // LINE-specific data structures and vocabulary.
    ("LineChannel", "LINE adapter type"),
    ("line_user_id", "a LINE-specific identity field"),
    ("LINE_", "LINE configuration / constants"),
    ("\"line\"", "a hard-coded channel name"),
    ("x-line-signature", "LINE webhook signature header"),
    ("reply_token", "LINE reply token"),
    ("replyToken", "LINE reply token"),
    ("ReplyToken", "LINE reply token"),
    ("flex_templates", "LINE Flex Message templates"),
    ("Flex", "LINE Flex Message markup"),
    ("altText", "LINE Flex Message field"),
    ("postback", "LINE button callback vocabulary"),
    ("Postback", "LINE button callback vocabulary"),
    // No other platform gets hard-coded in the core either.
    ("\"slack\"", "a hard-coded channel name"),
    ("\"teams\"", "a hard-coded channel name"),
    ("\"simulator\"", "a hard-coded channel name"),
    ("sim_", "a simulator user id convention"),
];

/// The domain core and the agents additionally stay free of transport libraries: no
/// web framework types, no HTTP client. (`llm` and `tools` hold HTTP adapters of their
/// own, so this rule is not applied to them.)
const TRANSPORT_FREE_LAYERS: &[&str] = &["src/core", "src/agents"];
const FORBIDDEN_TRANSPORT: &[(&str, &str)] = &[
    ("axum::", "the web framework"),
    ("reqwest::", "the HTTP client"),
    ("HeaderMap", "HTTP request details"),
];

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries =
        fs::read_dir(dir).unwrap_or_else(|e| panic!("cannot read {}: {e}", dir.display()));
    for entry in entries {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// Production code lines of one file: everything before the unit-test module, minus
/// comment lines, as `(line number, text)`.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    source
        .lines()
        .enumerate()
        .take_while(|(_, line)| line.trim() != "#[cfg(test)]")
        .filter(|(_, line)| !line.trim_start().starts_with("//"))
        .map(|(index, line)| (index + 1, line))
        .collect()
}

fn violations(layers: &[&str], forbidden: &[(&str, &str)]) -> Vec<String> {
    let root = manifest_dir();
    let mut found = Vec::new();
    for layer in layers {
        let mut files = Vec::new();
        rust_files(&root.join(layer), &mut files);
        assert!(
            !files.is_empty(),
            "no Rust files under {layer}: wrong path?"
        );
        for file in files {
            let source = fs::read_to_string(&file).expect("readable source file");
            let shown = file
                .strip_prefix(&root)
                .unwrap_or(&file)
                .display()
                .to_string();
            for (number, line) in production_lines(&source) {
                for (token, why) in forbidden {
                    if line.contains(token) {
                        found.push(format!(
                            "{shown}:{number}: `{token}` ({why})\n      {}",
                            line.trim()
                        ));
                    }
                }
            }
        }
    }
    found
}

#[test]
fn core_and_agents_know_nothing_about_any_messaging_platform() {
    let found = violations(CHANNEL_FREE_LAYERS, FORBIDDEN_IN_CHANNEL_FREE_LAYERS);
    assert!(
        found.is_empty(),
        "channel-specific code leaked into a channel-free layer. Move it into an adapter \
         under src/channels/ and reach it through core::messaging::MessageGateway.\n  {}",
        found.join("\n  ")
    );
}

#[test]
fn core_and_agents_are_free_of_transport_libraries() {
    let found = violations(TRANSPORT_FREE_LAYERS, FORBIDDEN_TRANSPORT);
    assert!(
        found.is_empty(),
        "transport details leaked into the core:\n  {}",
        found.join("\n  ")
    );
}

#[test]
fn the_engine_reaches_people_only_through_the_gateway_port() {
    let source = fs::read_to_string(manifest_dir().join("src/agents/workflow.rs"))
        .expect("workflow engine source");
    let code: String = production_lines(&source)
        .into_iter()
        .map(|(_, line)| line)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        code.contains("Arc<dyn MessageGateway>"),
        "the engine should hold the messaging port as a trait object"
    );
    assert!(
        !code.contains("MessagingChannel"),
        "the engine must not hold a concrete channel or the adapter SPI"
    );
}

#[test]
fn the_scanner_itself_catches_a_leak() {
    // Guard against the checks above passing because the scanner stopped looking.
    let leaky = "use crate::channels::LineChannelAdapter;\n\
                 // a comment mentioning reply_token is fine\n\
                 let id = employee.line_user_id.clone();\n\
                 #[cfg(test)]\n\
                 mod tests { const X: &str = \"line\"; }\n";
    let lines = production_lines(leaky);
    assert_eq!(
        lines.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        vec![1, 3],
        "comments and test modules are skipped, production lines are kept"
    );
    let hits: Vec<&str> = FORBIDDEN_IN_CHANNEL_FREE_LAYERS
        .iter()
        .map(|(token, _)| *token)
        .filter(|token| lines.iter().any(|(_, line)| line.contains(token)))
        .collect();
    assert_eq!(
        hits,
        vec![
            "crate::channels",
            "channels::",
            "LineChannel",
            "line_user_id"
        ]
    );
}
