# Release Readiness — Rejentt Orchestrator (F9)

Status: release readiness plan (pre-release). This document records what must be
verified before any experimental release of Rejentt Orchestrator. No automatic
publish or production claim is made. Owner release approval is required.

## Scope

- Ubuntu clean installation and smoke test
- Security/CI/review gates
- Apache-2.0 license notices
- SBOM/provenance/checksums
- Rollback and support scope

## Dependencies

This work package depends on ORC-F3 through ORC-F8 being accepted (merged into
`main`):

- ORC-F3: conformance test harness and behavioral parity evidence
- ORC-F4: hardening, optimization, threat model, fault injection, dependency audit
- ORC-F5: GitHub gateway and @rejentt routing
- ORC-F6A: multi-role and runtime adapter architecture
- ORC-F6B: Codex Cloud verification plan and adapter interface
- ORC-F7: MCP server and optional client interface
- ORC-F8: evidence-based deep review and benchmark harness

## Release readiness checklist

| Item | Description | Evidence required | Status |
|------|-------------|-------------------|--------|
| R1 | Clean Ubuntu installation from source | Build log, `cargo build --release --locked` output | Not started |
| R2 | Smoke test: CLI runs `rejentt --version` and a bounded task | Smoke test output, exit code 0 | Not started |
| R3 | All CI checks pass (fmt, clippy, build, test --locked) | CI run ID, all green | Not started |
| R4 | Independent review of release candidate PR | Reviewer approval, exact head SHA | Not started |
| R5 | Apache-2.0 license file present and correct | LICENSE file, SPDX headers | Not started |
| R6 | Third-party notices preserved | NOTICE, THIRD_PARTY_NOTICES.md | Not started |
| R7 | SBOM (dependency list with versions and licenses) | SBOM artifact, hash | Not started |
| R8 | Provenance evidence (toolchain version, commit SHA) | rust-toolchain.toml, git log | Not started |
| R9 | Artifact checksums (SHA-256) for release bundle | Checksum file | Not started |
| R10 | Rollback procedure documented and tested | Rollback steps, test result | Not started |
| R11 | Support scope defined (what is/is not supported) | Support scope document | Not started |
| R12 | Extensions disabled by default | Config audit, tests | Not started |

## Ubuntu clean installation and smoke test

### Installation

```bash
# Clone at the exact release tag
git clone https://github.com/rejenttai/rejentt-orchestrator.git
cd rejentt-orchestrator
git checkout <release-tag>

# Build
cargo build --release --locked

# Verify binary
./target/release/rejentt --version
```

### Smoke test

```bash
./target/release/rejentt --version
./target/release/rejentt task --no-config --goal "Smoke test" --max-actions 1
# At the action prompt, enter: complete Smoke test passed
# Expected: Task outcome: succeeded
```

## Security/CI/review gates

- All required CI checks must pass on the exact release candidate SHA.
- Independent review (not self-approval) must be complete for the release PR.
- Threat model (docs/threat-model.md) threats must be mitigated or accepted.
- Dependency audit (tests/dependency_audit.rs) must pass.

## Apache-2.0 license notices

- `LICENSE` file must be Apache License 2.0.
- `NOTICE` and `THIRD_PARTY_NOTICES.md` must list third-party components.
- All Rust package metadata must declare `license = "Apache-2.0"`.

## SBOM/provenance/checksums

- SBOM must list every dependency with version and license.
- Provenance must record Rust toolchain version (rust-toolchain.toml), product
  commit SHA, and build environment.
- SHA-256 checksums must be computed for every release artifact.

## Rollback

- The previous release tag must remain available.
- Rollback procedure: checkout previous tag, rebuild, redistribute previous
  artifacts.
- Rollback must be tested before release.

## Support scope

- Supported: Ubuntu 24.04 x86_64, CLI interface, bounded task execution,
  workspace file operations, model provider configuration (opt-in).
- Not supported: production SLAs, remote hosting, mobile, web, desktop,
  unspecified model providers, unofficial extensions.

## Release approval

Owner release approval is required before any experimental release. Approval
must be recorded in the Engineering repository with exact SHA and artifact
evidence.
