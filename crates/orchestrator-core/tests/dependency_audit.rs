//! Dependency audit for Rejentt Orchestrator baseline.
//!
//! Verifies that dependencies are minimal, reviewed, and free of heavyweight
//! services not required by the baseline. Safe Rust by default.

use std::collections::HashSet;

/// Expected baseline dependencies (runtime).
const BASELINE_DEPS: &[&str] = &["serde", "toml", "serde_json", "hmac", "sha2", "uuid"];

/// Expected dev dependencies (tests only).
const DEV_DEPS: &[&str] = &["tempfile"];

// Dependency names that are NOT allowed in baseline without separate approval.
const FORBIDDEN_BASELINE_DEPS: &[&str] = &[
    "tokio",
    "axum",
    "reqwest",
    "tracing",
    "clap",
    "rmcp",
    "hyper",
    "serde_json_wasm",
];

fn manifest_dir() -> String {
    std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR must be set by cargo")
}

fn repo_root() -> String {
    format!("{}/../..", manifest_dir())
}

/// Parse a simple TOML [dependencies] / [dev-dependencies] section.
fn parse_dep_section(content: &str, section: &str) -> HashSet<String> {
    let mut deps = HashSet::new();
    let mut in_section = false;

    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed == format!("[{section}]") {
            in_section = true;
            continue;
        }
        if in_section {
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                break; // next section
            }
            // dependency line: name = "version" or name = { ... }
            if let Some(name) = trimmed.split('=').next() {
                let name = name.trim();
                if !name.is_empty() {
                    deps.insert(name.to_string());
                }
            }
        }
    }
    deps
}

fn read_crate_cargo_toml() -> String {
    std::fs::read_to_string(format!("{}/Cargo.toml", manifest_dir()))
        .expect("crate Cargo.toml must exist")
}

#[test]
fn runtime_deps_are_minimal_and_reviewed() {
    let content = read_crate_cargo_toml();
    let deps = parse_dep_section(&content, "dependencies");

    // No forbidden heavyweight services in baseline.
    for dep in &deps {
        assert!(
            !FORBIDDEN_BASELINE_DEPS.contains(&dep.as_str()),
            "forbidden baseline dependency: {dep}"
        );
    }

    // All runtime deps should be in the baseline set (reviewed candidates).
    for dep in &deps {
        assert!(
            BASELINE_DEPS.contains(&dep.as_str()),
            "unexpected runtime dependency: {dep}"
        );
    }
}

#[test]
fn dev_deps_are_tests_only() {
    let content = read_crate_cargo_toml();
    let deps = parse_dep_section(&content, "dev-dependencies");

    for dep in &deps {
        assert!(
            DEV_DEPS.contains(&dep.as_str()),
            "unexpected dev dependency: {dep}"
        );
    }
}

#[test]
fn no_unsafe_code_in_library() {
    // Verify the crate root forbids unsafe_code by checking source files.
    let lib_rs = std::fs::read_to_string(format!("{}/src/lib.rs", manifest_dir()))
        .expect("lib.rs must exist");
    assert!(
        lib_rs.contains("#![forbid(unsafe_code)]"),
        "crate root must forbid unsafe_code"
    );
}

#[test]
fn workspace_has_single_crate() {
    let content = std::fs::read_to_string(format!("{}/Cargo.toml", repo_root()))
        .expect("root Cargo.toml must exist");
    assert!(content.contains("[workspace]"));
    assert!(content.contains("members = ["));
    assert!(content.contains("crates/orchestrator-core"));
}

#[test]
fn edition_and_rust_version_recorded() {
    let crate_toml = read_crate_cargo_toml();
    assert!(crate_toml.contains("edition = \"2024\""));
    assert!(crate_toml.contains("rust-version = \"1.89\""));
    assert!(crate_toml.contains("license = \"Apache-2.0\""));
}

#[test]
fn toolchain_pinned() {
    let toolchain =
        std::fs::read_to_string(format!("{}/../../rust-toolchain.toml", manifest_dir()))
            .expect("rust-toolchain.toml must exist");
    assert!(toolchain.contains("channel = \"1.89.0\""));
    assert!(toolchain.contains("target = \"x86_64-unknown-linux-gnu\""));
}

#[test]
fn ci_uses_pinned_toolchain() {
    let ci = std::fs::read_to_string(format!("{}/../../.github/workflows/ci.yml", manifest_dir()))
        .expect("ci.yml must exist");
    assert!(ci.contains("dtolnay/rust-toolchain@1.89.0"));
    assert!(ci.contains("test \"$(rustc --version | cut -d' ' -f2)\" = \"1.89.0\""));
}

#[test]
fn license_is_apache2() {
    let license = std::fs::read_to_string(format!("{}/../../LICENSE", manifest_dir()))
        .expect("LICENSE must exist");
    assert!(license.contains("Apache License"));
    assert!(license.contains("Version 2.0"));
}
