# Codex Cloud Integration Verification Plan

Status: verification plan (pre-implementation). This document records what must be
verified before any Codex Cloud adapter code is written. No adapter code may be
merged until the verification items below are approved and evidence is recorded.

## Objective

Verify the official, supported Codex Cloud start/resume/result interface,
access terms, thread IDs, model selection, exact revision, and evidence capture
requirements before considering any adapter integration.

## Governing rules

- Verify first; implement only after the supported interface is confirmed.
- Access/terms, thread IDs, model selection, exact revision, and evidence
  capture must all be confirmed.
- If blocked, record and stop adapter work.
- No unofficial endpoint.
- No session credential reuse.
- Extensions remain disabled by default until individually authorized.

## Verification items

| Item | Description | Evidence required | Status |
|------|-------------|-------------------|--------|
| V1 | Official Codex Cloud start/resume/result interface documented and publicly accessible | Link to official docs, version/date | Not started |
| V2 | Access terms and conditions reviewed; commercial/license terms acceptable | Link to terms, date reviewed | Not started |
| V3 | Thread ID model: how threads are created, identified, and resumed | Interface spec section | Not started |
| V4 | Model selection: which models are available, how selection is passed, constraints | Interface spec section | Not started |
| V5 | Exact revision of the interface being verified (commit/tag/date) | Revision identifier | Not started |
| V6 | Evidence capture: what logs/metrics/artifacts the interface produces | Interface spec section | Not started |
| V7 | Authentication model: how the orchestrator authenticates to Cloud | Interface spec section | Not started |
| V8 | Smoke test plan: isolated start/resume/result against a test thread | Test results, artifact hashes | Not started |

## Acceptance criteria

- All V1–V8 items have recorded evidence.
- The interface is officially supported (not experimental/undocumented).
- Access terms permit orchestrator integration.
- No unofficial endpoint or session credential reuse is required.
- Evidence hashes and revision recorded in project records outside the public product repository.

## Deliverables (only after verification passes)

If V1–V8 are accepted, the following may be implemented:

1. Codex Cloud adapter trait (`src/codex_cloud.rs`) — interface only, disabled by default.
2. Smoke tests against the verified interface (isolated test thread).
3. Evidence capture for start/resume/result calls.

If any V item cannot be verified, record the blocker and stop adapter work.

## Relationship to other work

- Depends on the multi-role and runtime adapter architecture.
- The Cloud adapter will use the `RuntimeInterface` trait from that architecture.
- Extensions disabled by default: no Cloud integration is active unless
  explicitly enabled by Owner authorization.

## Evidence storage

All verification evidence (links, revision identifiers, test results, artifact
hashes) is recorded in project engineering records outside the public product
repository. No restricted evidence is stored in the public product
repository.
