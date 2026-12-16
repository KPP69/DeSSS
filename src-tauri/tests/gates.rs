//! Repository-wide static architecture, hygiene, and documentation gates.
//! Run fast on its own via: `cargo test --locked --manifest-path src-tauri/Cargo.toml --test gates`

use proptest::prelude::*;

proptest! {
    /// CE5 invariant: All 6 canonical exchange IDs map to capitalized display labels
    /// (never raw lowercase), and backend/frontend log sources stay inside the closed
    /// Chinese set `["账户", "策略", "行情", "委托", "系统"]` (aligned with ConsoleDrawer SOURCE_OPTIONS).
    #[test]
    fn prop_log_source_closed_set_and_venue_labels(ex_idx in 0usize..6) {
        let venues = deun_lib::venues::all();
        let ex_id = venues[ex_idx % venues.len()].id();
        let label = deun_lib::core::util::exchange_label(ex_id);
        prop_assert!(!label.is_empty());
        prop_assert_ne!(label, ex_id, "exchange_label must not return raw lowercase id: {}", ex_id);

        let arcus_src = include_str!("../src/venues/arcus/rest.rs");
        prop_assert!(!arcus_src.contains("&adapter_name"), "arcus/rest.rs must not log raw adapter_name");
        prop_assert!(arcus_src.contains("\"账户\""));
    }
}

/// Doc hygiene & anti-staleness gate:
/// - Deprecated redundant docs must stay deleted.
/// - Every repo-relative path referenced in backticks across `README.md`, `AGENTS.md`,
///   and `docs/*.md` must exist on disk.
/// - Removed legacy paths/identifiers must not reappear in any documentation.
/// - No fenced code block line may exceed 78 display columns and no table > 4 columns.
#[test]
fn docs_referenced_repo_paths_exist() {
    use std::fs;
    use std::path::Path;

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("src-tauri parent is repo root");

    for removed in [
        "ARCHITECTURE.md",
        "CLAUDE.md",
        "docs/BACKEND.md",
        "docs/FRONTEND.md",
        "docs/INVARIANTS.md",
    ] {
        assert!(
            !repo_root.join(removed).exists(),
            "legacy redundant doc must not exist: {removed}"
        );
    }

    let mut doc_files = vec![repo_root.join("README.md"), repo_root.join("AGENTS.md")];
    let docs_dir = repo_root.join("docs");
    if let Ok(entries) = fs::read_dir(&docs_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("md") {
                doc_files.push(p);
            }
        }
    }
    doc_files.sort();
    assert!(
        doc_files.len() >= 5,
        "expected README.md, AGENTS.md, and docs/{{ARCHITECTURE,STRATEGIES,VENUES}}.md"
    );

    const PREFIXES: &[&str] = &["src/", "src-tauri/", ".github/", "scripts/", "docs/"];
    const FORBIDDEN: &[&str] = &[
        "execution/maker.rs",
        "venues/asterdex",
        "strategy/instant",
        "InstantStrategyEditor",
        "lighter-signer",
        "AsterDEX",
        "asterdex",
        "即时套利",
        "Maker Notify",
        "换币",
        "选币",
    ];

    // Only `docs/assets/logo.svg` (referenced by README.md) is permitted in docs/assets/.
    let logo_svg = docs_dir.join("assets").join("logo.svg");
    assert!(logo_svg.exists(), "README brand asset missing: docs/assets/logo.svg");
    let readme_text = fs::read_to_string(repo_root.join("README.md")).expect("read README.md");
    assert!(
        readme_text.contains("docs/assets/logo.svg"),
        "README.md must reference docs/assets/logo.svg"
    );
    let assets_dir = docs_dir.join("assets");
    if let Ok(entries) = fs::read_dir(&assets_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("svg") {
                assert_eq!(
                    p.file_name().and_then(|n| n.to_str()),
                    Some("logo.svg"),
                    "unreferenced orphan SVG must not exist in docs/assets/: {}",
                    p.display()
                );
            }
        }
    }

    for doc_path in &doc_files {
        let content = fs::read_to_string(doc_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", doc_path.display()));
        let rel_doc = doc_path
            .strip_prefix(repo_root)
            .unwrap_or(doc_path)
            .display()
            .to_string();

        for banned in FORBIDDEN {
            assert!(
                !content.contains(banned),
                "deprecated identifier `{banned}` found in {rel_doc}"
            );
        }

        let display_width = |s: &str| -> usize {
            s.chars().map(|c| if c.is_ascii() { 1 } else { 2 }).sum()
        };

        let mut in_fence = false;
        for line in content.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("```") {
                in_fence = !in_fence;
                continue;
            }
            if in_fence {
                let w = display_width(line);
                assert!(
                    w <= 78,
                    "code block line exceeds 78 display columns ({w}) in {rel_doc}: {line}"
                );
                continue;
            }
            // Reject wide Markdown tables (>4 columns) that require horizontal scrolling.
            if trimmed.starts_with('|') && trimmed.contains("---") {
                let cols = trimmed
                    .trim_matches('|')
                    .split('|')
                    .filter(|c| c.contains("---"))
                    .count();
                assert!(
                    cols <= 4,
                    "wide markdown table ({cols} cols > 4) forbidden in {rel_doc}: {trimmed}"
                );
            }
            let mut rest = line;
            while let Some(start) = rest.find('`') {
                let after = &rest[start + 1..];
                let Some(end) = after.find('`') else {
                    break;
                };
                let span = after[..end].trim();
                rest = &after[end + 1..];

                if !PREFIXES.iter().any(|p| span.starts_with(p)) {
                    continue;
                }
                let path_part = span.split("::").next().unwrap_or(span).trim();
                if path_part.contains('*')
                    || path_part.contains('{')
                    || path_part.contains('<')
                    || path_part.contains(char::is_whitespace)
                {
                    continue;
                }
                assert!(
                    repo_root.join(path_part).exists(),
                    "broken repo path `{path_part}` referenced in {rel_doc}"
                );
            }
        }
    }
}

/// Automated static architecture gates (mechanizing AGENTS.md redlines):
/// 1) No direct `.send().await` outside `src-tauri/src/net/mod.rs` (enforces `send_write`/`send_read`).
/// 2) No `.place_order(` or `.cancel_order(` outside `execution/` and `venues/` (single write path).
/// 3) No hardcoded venue IDs outside `venues/` and `core/util.rs` (capability-driven).
/// 4) `Cargo.toml` contains no `aws-lc-rs` or `native-tls` (`ring` TLS only).
/// 5) No UTF-8 BOM in Rust sources or build scripts.
/// 6) Zero `.unwrap()` in production Rust sources (`#[cfg(test)]` excluded).
/// 7) Redline #3: `strategy/rescue/` and `close_strategy_positions*` never auto-disable a strategy.
/// 8) Single source of truth for order error classification (`core::error::classify_order_error`).
#[test]
fn static_architecture_gates_hold() {
    use std::fs;
    use std::path::{Path, PathBuf};

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    const VENUE_IDS: &[&str] = &[
        "\"hyperliquid\"",
        "\"entropy\"",
        "\"lighter\"",
        "\"lighter_robinhood\"",
        "\"arcus\"",
        "\"ondoperps\"",
    ];
    const ORDER_ERROR_TOKENS: &[&str] = &[
        "FILL_WILL_EXCEED_TRADING_BOUND",
        "-2019",
        "-4164",
        "21753",
        "21638",
        "min_quote_amount",
        "not enough margin",
    ];
    let mut checked_close_fns = 0usize;
    let mut checked_log_calls = 0usize;

    for path in &files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel.contains("test") || rel.contains("props") {
            continue;
        }
        let raw = fs::read_to_string(path).expect("read rust source");
        let prod = raw.split("#[cfg(test)]").next().unwrap_or(&raw);

        assert!(
            !prod.contains("已释放（策略停止）"),
            "hardcoded stream release reason forbidden in {rel}"
        );
        assert!(
            !prod.contains("按 NaN"),
            "internal NaN jargon forbidden in user-facing logs in {rel}"
        );
        if rel != "net/mod.rs" {
            assert!(
                !prod.contains(".send().await"),
                "direct `.send().await` outside net/mod.rs in {rel}"
            );
        }
        if !rel.starts_with("execution/") && !rel.starts_with("venues/") {
            for line in prod.lines() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains(".place_order(") && !t.contains(".cancel_order("),
                    "adapter write path bypassed outside execution/ in {rel}: {t}"
                );
            }
        }
        if !rel.starts_with("venues/") && rel != "core/util.rs" {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for vid in VENUE_IDS {
                    assert!(
                        !t.contains(vid),
                        "hardcoded venue ID {vid} in production {rel}:{}: {t}",
                        idx + 1
                    );
                }
            }
        }
        // 6) Zero `.unwrap()` in production code.
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") {
                continue;
            }
            assert!(
                !t.contains(".unwrap()"),
                "`.unwrap()` forbidden in production {rel}:{}: {t}",
                idx + 1
            );
        }
        // 7) Redline #3: rescue & manual strategy close never auto-disable a strategy.
        if rel.starts_with("strategy/rescue/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains("disable_instance") && !t.contains(".enabled = false"),
                    "rescue must never auto-disable strategy in {rel}:{}: {t}",
                    idx + 1
                );
            }
        }
        if rel == "strategy/runtime/mod.rs" {
            let mut in_close_fn = false;
            let mut depth: i32 = 0;
            let mut saw_open = false;
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if !in_close_fn && !t.starts_with("//") && t.contains("fn close_strategy_positions") {
                    in_close_fn = true;
                    depth = 0;
                    saw_open = false;
                    checked_close_fns += 1;
                }
                if in_close_fn && !t.starts_with("//") {
                    assert!(
                        !t.contains("disable_instance") && !t.contains(".enabled = false"),
                        "close_strategy_positions* must never auto-disable strategy in {rel}:{}: {t}",
                        idx + 1
                    );
                    for ch in t.chars() {
                        if ch == '{' {
                            depth += 1;
                            saw_open = true;
                        } else if ch == '}' {
                            depth -= 1;
                        }
                    }
                    if saw_open && depth <= 0 {
                        in_close_fn = false;
                    }
                }
            }
        }
        // Strip `//` line comments outside string literals so multiline-normalized gates
        // cannot be bypassed by rustfmt wrapping or trailing comments.
        let no_line_comments: String = prod
            .lines()
            .map(|line| {
                let mut in_str = false;
                let mut escaped = false;
                let bytes = line.as_bytes();
                let mut i = 0;
                while i < bytes.len() {
                    let b = bytes[i];
                    if in_str {
                        if escaped {
                            escaped = false;
                        } else if b == b'\\' {
                            escaped = true;
                        } else if b == b'"' {
                            in_str = false;
                        }
                    } else if b == b'"' {
                        in_str = true;
                    } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        return &line[..i];
                    }
                    i += 1;
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n");
        let compact_ws: String = no_line_comments
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();

        // Gate A: forbid lock-poisoning `.lock().ok()` / `.read().ok()` / `.write().ok()`
        // across both single-line and rustfmt-wrapped multi-line chains.
        for pat in [".lock().ok()", ".read().ok()", ".write().ok()"] {
            assert!(
                !compact_ws.contains(pat),
                "lock-poisoning silent `{pat}` forbidden in production {rel}"
            );
        }

        // Gate B & C: statement-level scan (multiline-proof) for `let _ = ...;`
        let mut stmt_cursor = no_line_comments.as_str();
        while let Some(pos) = stmt_cursor.find("let _ =") {
            let rest = &stmt_cursor[pos..];
            let stmt_end = rest.find(';').unwrap_or(rest.len());
            let stmt = &rest[..stmt_end];
            stmt_cursor = &rest[7..];
            if stmt.contains("save_strategy_record")
                || stmt.contains("set_setting")
                || stmt.contains("execute_batch(\"BEGIN")
                || stmt.contains("execute_batch(\"COMMIT")
            {
                panic!(
                    "critical persistence error swallowed via `let _ =` in production {rel}: {}",
                    stmt.trim()
                );
            }
            assert!(
                !(stmt.contains("tokio::time::timeout") && stmt.contains(".lock()")),
                "lock-and-drop race `let _ = tokio::time::timeout(..., lock.lock())` forbidden in {rel}: {}",
                stmt.trim()
            );
        }

        // Real repo-wide log-source closed-set check aligned with ConsoleDrawer SOURCE_OPTIONS
        // (supports both single-line/multi-line calls and literal or variable `level` args).
        const ALLOWED_LOG_SOURCES: &[&str] = &["账户", "策略", "行情", "委托", "系统"];
        let mut cursor = no_line_comments.as_str();
        while let Some(pos) = cursor.find(".log(") {
            let after_open = &cursor[pos + 5..];
            cursor = after_open;
            // Find the first top-level comma separating arg1 (level) and arg2 (source).
            let mut depth = 0i32;
            let mut in_str = false;
            let mut escaped = false;
            let mut comma_idx = None;
            for (i, ch) in after_open.char_indices() {
                if in_str {
                    if escaped {
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == '"' {
                        in_str = false;
                    }
                    continue;
                }
                match ch {
                    '"' => in_str = true,
                    '(' | '[' | '{' => depth += 1,
                    ')' | ']' | '}' => {
                        if depth == 0 {
                            break;
                        }
                        depth -= 1;
                    }
                    ',' if depth == 0 => {
                        comma_idx = Some(i);
                        break;
                    }
                    _ => {}
                }
            }
            if let Some(ci) = comma_idx {
                let after_comma = after_open[ci + 1..].trim_start();
                if let Some(after_q2) = after_comma.strip_prefix('"') {
                    if let Some(end_q2) = after_q2.find('"') {
                        let src_lit = &after_q2[..end_q2];
                        checked_log_calls += 1;
                        assert!(
                            ALLOWED_LOG_SOURCES.contains(&src_lit),
                            "log source `{src_lit}` outside closed set {ALLOWED_LOG_SOURCES:?} in {rel}"
                        );
                    }
                }
            }
        }
        // 8) Single source of truth for order error classification (`core::error::classify_order_error`).
        if rel.starts_with("strategy/") || rel.starts_with("execution/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for tok in ORDER_ERROR_TOKENS {
                    assert!(
                        !t.contains(tok),
                        "hardcoded order error token `{tok}` in {rel}:{} (use core::error::classify_order_error): {t}",
                        idx + 1
                    );
                }
            }
        }
    }
    assert!(
        checked_close_fns >= 1,
        "expected at least one `close_strategy_positions*` function in strategy/runtime/mod.rs"
    );
    assert!(
        checked_log_calls >= 30,
        "expected >= 30 `.log(...)` literal calls checked repo-wide, got {checked_log_calls}"
    );

    let cargo_toml = fs::read_to_string(manifest_dir.join("Cargo.toml")).expect("read Cargo.toml");
    assert!(
        !cargo_toml.contains("aws-lc-rs"),
        "aws-lc-rs forbidden in Cargo.toml (use ring)"
    );
    assert!(
        !cargo_toml.contains("native-tls"),
        "native-tls forbidden in Cargo.toml (use ring)"
    );

    // 5) No UTF-8 BOM in Rust sources or build scripts.
    let gen_icon = manifest_dir.parent().unwrap().join("scripts/gen_icon.py");
    for p in files.iter().chain(std::iter::once(&gen_icon)) {
        let bytes = fs::read(p).expect("read file bytes for BOM check");
        assert!(
            !bytes.starts_with(&[0xEF, 0xBB, 0xBF]),
            "UTF-8 BOM forbidden in {}",
            p.display()
        );
    }
}
