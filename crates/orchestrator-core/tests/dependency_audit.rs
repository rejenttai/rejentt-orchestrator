//! Dependency audit for Rejentt Orchestrator baseline.
//!
//! Verifies that dependencies are minimal, reviewed, and free of heavyweight
//! services not required by the baseline. Safe Rust by default.

#![forbid(unsafe_code)]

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

/// Collects dependency package names from one dependency table.
fn collect_dependency_table(table: &toml::Table, deps: &mut HashSet<String>) {
    for (key, value) in table {
        let package = value
            .as_table()
            .and_then(|entry| entry.get("package"))
            .and_then(toml::Value::as_str);
        deps.insert(package.unwrap_or(key).to_string());
    }
}

/// Parses a Cargo manifest and collects dependency package names from the
/// top-level and target-specific `[dependencies]` / `[dev-dependencies]`
/// tables, including table-form entries and renamed packages.
fn parse_dep_names(content: &str, section: &str) -> HashSet<String> {
    let manifest: toml::Table = content.parse().expect("Cargo.toml must be valid TOML");
    let mut deps = HashSet::new();

    if let Some(table) = manifest.get(section).and_then(toml::Value::as_table) {
        collect_dependency_table(table, &mut deps);
    }

    if let Some(targets) = manifest.get("target").and_then(toml::Value::as_table) {
        for target in targets.values() {
            if let Some(table) = target
                .as_table()
                .and_then(|target| target.get(section))
                .and_then(toml::Value::as_table)
            {
                collect_dependency_table(table, &mut deps);
            }
        }
    }

    deps
}

/// Returns the dependency names that violate the reviewed allowlist for a
/// manifest content string.
fn audit_dependency_names(content: &str, section: &str, allowed: &[&str]) -> Vec<String> {
    let mut violations: Vec<String> = parse_dep_names(content, section)
        .into_iter()
        .filter(|dep| !allowed.contains(&dep.as_str()))
        .collect();
    violations.sort();
    violations
}

fn read_crate_cargo_toml() -> String {
    std::fs::read_to_string(format!("{}/Cargo.toml", manifest_dir()))
        .expect("crate Cargo.toml must exist")
}

#[test]
fn runtime_deps_are_minimal_and_reviewed() {
    let content = read_crate_cargo_toml();
    let deps = parse_dep_names(&content, "dependencies");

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
    let deps = parse_dep_names(&content, "dev-dependencies");

    for dep in &deps {
        assert!(
            DEV_DEPS.contains(&dep.as_str()),
            "unexpected dev dependency: {dep}"
        );
    }
}

#[test]
fn dependency_parser_handles_comments_inline_tables_and_table_forms() {
    let manifest = r#"
[dependencies]
# commented-out = "0.1"
serde = { version = "1", features = ["derive"] }
toml = "0.8"

[dependencies.sha2]
version = "0.10"

[dependencies.renamed]
package = "uuid"
version = "1"
"#;
    let deps = parse_dep_names(manifest, "dependencies");
    let expected = HashSet::from([
        "serde".to_string(),
        "toml".to_string(),
        "sha2".to_string(),
        "uuid".to_string(),
    ]);
    assert_eq!(deps, expected);

    let deps_with_comment = parse_dep_names(
        "[dependencies]\nserde = \"1\"\n# removed = \"1\"\n",
        "dependencies",
    );
    assert_eq!(deps_with_comment, HashSet::from(["serde".to_string()]));
}

#[test]
fn dependency_parser_includes_target_specific_tables() {
    let runtime_manifest = r#"
[dependencies]
serde = "1"

[target.'cfg(unix)'.dependencies]
reqwest = "0.12"
"#;
    let runtime_deps = parse_dep_names(runtime_manifest, "dependencies");
    assert!(runtime_deps.contains("reqwest"));
    assert_eq!(
        audit_dependency_names(runtime_manifest, "dependencies", BASELINE_DEPS),
        vec!["reqwest".to_string()]
    );

    let dev_manifest = r#"
[dev-dependencies]
tempfile = "3"

[target."cfg(unix)".dev-dependencies]
tokio = "1"
"#;
    let dev_deps = parse_dep_names(dev_manifest, "dev-dependencies");
    assert!(dev_deps.contains("tokio"));
    assert_eq!(
        audit_dependency_names(dev_manifest, "dev-dependencies", DEV_DEPS),
        vec!["tokio".to_string()]
    );
}

#[test]
fn dependency_parser_resolves_renamed_packages() {
    let manifest = r#"
[dependencies]
serde_alias = { package = "serde", version = "1" }

[target.'cfg(target_os = "linux")'.dependencies]
http_client = { package = "reqwest", version = "0.12" }
"#;
    let deps = parse_dep_names(manifest, "dependencies");
    assert!(deps.contains("serde"));
    assert!(deps.contains("reqwest"));
    assert!(!deps.contains("serde_alias"));
    assert!(!deps.contains("http_client"));
    assert_eq!(
        audit_dependency_names(manifest, "dependencies", BASELINE_DEPS),
        vec!["reqwest".to_string()]
    );
}

#[test]
fn no_unsafe_code_in_crate_roots() {
    let root = repo_root();
    let roots = [
        format!("{}/crates/orchestrator-core/src/lib.rs", root),
        format!("{}/crates/orchestrator-core/src/main.rs", root),
        format!(
            "{}/crates/orchestrator-core/tests/dependency_audit.rs",
            root
        ),
        format!(
            "{}/crates/orchestrator-core/tests/conformance_harness.rs",
            root
        ),
        format!("{}/crates/orchestrator-core/tests/fault_injection.rs", root),
        format!("{}/crates/orchestrator-core/tests/cli_binary.rs", root),
        format!("{}/benches/startup_bench.rs", root),
    ];

    for path in roots {
        let source = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {path}: {error}"));
        let has_forbid = source
            .lines()
            .any(|line| line.trim() == "#![forbid(unsafe_code)]");
        assert!(has_forbid, "{path} must forbid unsafe_code");
    }

    let fixture = std::fs::read_to_string(format!(
        "{}/tests/fixtures/compile-fail/forbid_unsafe_code.rs",
        root
    ))
    .expect("compile-fail fixture must exist");
    assert!(fixture.contains("unsafe {"));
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

fn collect_public_files(
    dir: &std::path::Path,
    files: &mut Vec<std::path::PathBuf>,
) -> Result<(), String> {
    let entries = std::fs::read_dir(dir)
        .map_err(|error| format!("failed to read {}: {error}", dir.display()))?;
    for entry in entries {
        let entry =
            entry.map_err(|error| format!("failed to read entry in {}: {error}", dir.display()))?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name == ".git" || name == "target" {
            continue;
        }
        let file_type = entry
            .file_type()
            .map_err(|error| format!("failed to stat {}: {error}", path.display()))?;
        if file_type.is_symlink() {
            return Err(format!(
                "symlinks are not permitted in the public tree: {}",
                path.display()
            ));
        }
        if file_type.is_dir() {
            collect_public_files(&path, files)?;
        } else if file_type.is_file() {
            files.push(path);
        }
    }
    Ok(())
}

/// Finds a private-repository-style token, a non-public RejenttAI repository
/// reference, or an internal work-item-shaped identifier (for example an
/// uppercase prefix followed by `-F` and digits).
fn find_private_marker(text: &str) -> Option<String> {
    if text.contains("rejentt-orchestrator-") {
        return Some("private-repository-style token".to_string());
    }

    let repo_prefix = "rejenttai/";
    let mut rest = text;
    while let Some(index) = rest.find(repo_prefix) {
        let after = &rest[index + repo_prefix.len()..];
        let repo: String = after
            .chars()
            .take_while(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
            .collect();
        let repo = repo.trim_end_matches(['.', ',', ';', ':', ')', ']']);
        let repo = repo.strip_suffix(".git").unwrap_or(repo);
        if !repo.is_empty() && !matches!(repo, "rejentt-orchestrator" | "rejentt") {
            return Some(format!("non-public repository reference: {repo}"));
        }
        rest = after;
    }

    let bytes = text.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] == b'-'
            && bytes.get(index + 1) == Some(&b'F')
            && bytes.get(index + 2).is_some_and(u8::is_ascii_digit)
        {
            let mut start = index;
            while start > 0 && bytes[start - 1].is_ascii_uppercase() {
                start -= 1;
            }
            let boundary = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
            if boundary && index - start >= 2 {
                let mut end = index + 3;
                while end < bytes.len() && bytes[end].is_ascii_uppercase() {
                    end += 1;
                }
                return Some(format!("internal work-item marker: {}", &text[start..end]));
            }
        }
    }
    None
}

fn scan_public_tree(root: &std::path::Path) -> Result<Vec<String>, String> {
    let mut files = Vec::new();
    collect_public_files(root, &mut files)?;
    if files.is_empty() {
        return Err(format!("no files found under {}", root.display()));
    }
    let mut violations = Vec::new();
    for path in files {
        let relative = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        // This test file contains the detector patterns themselves.
        if relative == "crates/orchestrator-core/tests/dependency_audit.rs" {
            continue;
        }
        if let Some(marker) = find_private_marker(&relative) {
            violations.push(format!("{relative}: private marker in path: {marker}"));
            continue;
        }
        let Ok(content) = std::fs::read_to_string(&path) else {
            continue;
        };
        if let Some(marker) = find_private_marker(&content) {
            violations.push(format!("{relative}: contains {marker}"));
        }
    }
    Ok(violations)
}

#[test]
fn no_private_engineering_identifiers_in_public_tree() {
    let root = std::fs::canonicalize(repo_root()).expect("repository root must exist");
    let mut files = Vec::new();
    collect_public_files(&root, &mut files).expect("public tree must be traversable");
    for expected in [
        "Cargo.toml",
        "README.md",
        "crates/orchestrator-core/src/lib.rs",
        ".github/workflows/ci.yml",
    ] {
        assert!(
            files.iter().any(|path| path.ends_with(expected)),
            "expected public file was not scanned: {expected}"
        );
    }
    let violations = scan_public_tree(&root).expect("public tree scan must complete");
    assert!(
        violations.is_empty(),
        "public tree contains private engineering identifiers: {violations:?}"
    );
}

#[test]
fn public_tree_scanner_detects_planted_markers() {
    let root = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        root.path().join("README.md"),
        "See https://github.com/rejenttai/rejentt-orchestrator and ABC-123.\n",
    )
    .expect("write clean file");
    assert!(
        scan_public_tree(root.path())
            .expect("clean scan")
            .is_empty()
    );

    std::fs::write(
        root.path().join("bad.md"),
        "See https://github.com/rejenttai/private-example for details.\n",
    )
    .expect("write planted file");
    let violations = scan_public_tree(root.path()).expect("planted scan");
    assert!(
        violations
            .iter()
            .any(|entry| entry.contains("non-public repository reference")),
        "{violations:?}"
    );
    assert!(
        find_private_marker("See rejenttai/rejentt-orchestrator.").is_none()
            && find_private_marker("Clone rejenttai/rejentt-orchestrator.git.").is_none(),
        "public repository references followed by punctuation must be accepted"
    );

    std::fs::write(
        root.path().join("bad.md"),
        "See https://github.com/rejenttai/rejentt-orchestrator-example and XYZ-F42.\n",
    )
    .expect("write planted file");
    let violations = scan_public_tree(root.path()).expect("planted scan");
    assert!(
        violations.iter().any(|entry| entry.contains("private")),
        "{violations:?}"
    );

    std::fs::write(
        root.path().join("bad.md"),
        "Work item XYZ-F42 must stay private.\n",
    )
    .expect("write planted work item");
    let violations = scan_public_tree(root.path()).expect("work-item scan");
    assert!(
        violations.iter().any(|entry| entry.contains("work-item")),
        "{violations:?}"
    );

    #[cfg(unix)]
    {
        std::fs::write(root.path().join("bad.md"), "clean\n").expect("reset file");
        let outside = tempfile::tempdir().expect("outside tempdir");
        std::fs::write(outside.path().join("secret.md"), "XYZ-F42\n").expect("write target");
        std::os::unix::fs::symlink(
            outside.path().join("secret.md"),
            root.path().join("link.md"),
        )
        .expect("create symlink");
        let error = scan_public_tree(root.path()).expect_err("symlink must be rejected");
        assert!(error.contains("symlink"), "{error}");
    }
}
