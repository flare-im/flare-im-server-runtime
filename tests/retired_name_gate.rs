//! The retired product name must not come back in tracked files.
//!
//! Every tracked text file is searched case-insensitively for the retired name. A hit fails
//! unless it is one of the `ALLOWED` tokens; this file itself is the only exempt path.

use std::path::Path;
use std::process::Command;

/// Built from parts so the gate does not match its own needle.
fn needle() -> String {
    ["so", "cial"].concat()
}

/// Nothing in this repository keeps the retired name.
const ALLOWED: &[&str] = &[];

const EXEMPT: &[&str] = &["tests/retired_name_gate.rs"];

fn violations(root: &Path) -> Vec<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["ls-files", "-z"])
        .output()
        .expect("git must be available to run the retired name gate");
    assert!(output.status.success(), "git ls-files failed");
    let needle = needle();
    let mut hits = Vec::new();
    for path in String::from_utf8_lossy(&output.stdout).split('\0') {
        if path.is_empty() || EXEMPT.contains(&path) {
            continue;
        }
        if path.to_lowercase().contains(&needle) {
            hits.push(format!("{path}: file name"));
        }
        let Ok(text) = std::fs::read_to_string(root.join(path)) else {
            continue;
        };
        for (number, line) in text.lines().enumerate() {
            let mut line = line.to_string();
            for token in ALLOWED {
                line = line.replace(token, "");
            }
            if line.to_lowercase().contains(&needle) {
                hits.push(format!("{path}:{}: {}", number + 1, line.trim()));
            }
        }
    }
    hits
}

#[test]
fn tracked_files_do_not_use_the_retired_name() {
    let hits = violations(&Path::new(env!("CARGO_MANIFEST_DIR")).join("."));
    assert!(hits.is_empty(), "retired name found:\n{}", hits.join("\n"));
}
