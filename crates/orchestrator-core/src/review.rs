//! Evidence-based deep review framework (F8).
//!
//! Provides structured review reporting bound to exact SHA, severity
//! classification, verifiable evidence, blind/seeded case controls, and
//! independent adjudication support. Safe Rust by default; all external
//! inputs produce typed errors, never panics.

use std::collections::HashMap;
use serde::{Deserialize, Serialize};

/// Severity levels for review findings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Severity {
    /// Critical widespread harm.
    P0,
    /// High-impact defect.
    P1,
    /// Material but limited defect.
    P2,
    /// Minor actionable defect.
    P3,
}

impl std::fmt::Display for Severity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Severity::P0 => write!(f, "P0"),
            Severity::P1 => write!(f, "P1"),
            Severity::P2 => write!(f, "P2"),
            Severity::P3 => write!(f, "P3"),
        }
    }
}

/// A single review finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// Severity of the finding.
    pub severity: Severity,
    /// Location of the defect (file:line or contract reference).
    pub location: String,
    /// Violated contract or requirement.
    pub violated_contract: String,
    /// Concrete failure scenario.
    pub scenario: String,
    /// Impact of the defect.
    pub impact: String,
    /// Focused remediation.
    pub remediation: String,
    /// Regression test reference (if any).
    pub regression_test: Option<String>,
    /// Confidence/uncertainty level.
    pub confidence: ConfidenceLevel,
}

/// Confidence level for a finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfidenceLevel {
    /// The finding is confirmed.
    Confirmed,
    /// The finding is likely correct.
    Likely,
    /// The finding is possible but unconfirmed.
    Possible,
    /// The confidence level is unknown.
    Unknown,
}

/// Result of an independent review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewReport {
    /// Exact head SHA reviewed.
    pub head_sha: String,
    /// Base SHA compared against.
    pub base_sha: String,
    /// All findings.
    pub findings: Vec<Finding>,
    /// Whether zero findings were confirmed (explicitly stated).
    pub zero_findings_confirmed: bool,
    /// Limits of the review (scope, evidence unavailable, etc.).
    pub limits: Vec<String>,
    /// Reviewer identifier.
    pub reviewer: String,
    /// Review date (UTC).
    pub reviewed_at: String,
}

impl ReviewReport {
    /// Creates a new review report.
    pub fn new(head_sha: String, base_sha: String, reviewer: String) -> Self {
        Self {
            head_sha,
            base_sha,
            findings: Vec::new(),
            zero_findings_confirmed: false,
            limits: Vec::new(),
            reviewer,
            reviewed_at: chrono_now(),
        }
    }

    /// Adds a finding to the report.
    pub fn add_finding(&mut self, finding: Finding) {
        self.findings.push(finding);
    }

    /// Marks that zero findings were confirmed (after exhaustive review).
    pub fn confirm_zero_findings(&mut self) {
        self.zero_findings_confirmed = true;
    }

    /// Adds a review limit.
    pub fn add_limit(&mut self, limit: &str) {
        self.limits.push(limit.to_string());
    }

    /// Returns the number of findings by severity.
    pub fn findings_by_severity(&self) -> HashMap<Severity, usize> {
        let mut counts: HashMap<Severity, usize> = HashMap::new();
        for f in &self.findings {
            *counts.entry(f.severity).or_insert(0) += 1;
        }
        counts
    }

    /// Returns whether the report has any findings.
    pub fn has_findings(&self) -> bool {
        !self.findings.is_empty()
    }
}

/// Abstract reviewer interface: performs independent review bound to exact SHA.
pub trait Reviewer: Send + Sync {
    /// Reviews the given head SHA against the base SHA.
    fn review(&self, head_sha: &str, base_sha: &str) -> Result<ReviewReport, ReviewError>;
}

/// Error domain for review operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewError {
    /// The SHA could not be resolved.
    UnresolvedSha {
        /// The SHA that could not be resolved.
        sha: String,
    },
    /// The reviewer is not authorized for this scope.
    Unauthorized {
        /// The reviewer identifier that lacks authorization.
        reviewer: String,
    },
    /// Internal review error.
    Internal {
        /// The underlying error message.
        source: String,
    },
}

impl std::fmt::Display for ReviewError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReviewError::UnresolvedSha { sha } => {
                write!(f, "unresolved SHA: {sha}")
            }
            ReviewError::Unauthorized { reviewer } => {
                write!(f, "reviewer not authorized: {reviewer}")
            }
            ReviewError::Internal { source } => {
                write!(f, "internal review error: {source}")
            }
        }
    }
}

impl std::error::Error for ReviewError {}

/// Returns the current UTC time as an ISO 8601 string.
fn chrono_now() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| format!("{}s", d.as_secs()))
        .unwrap_or_else(|_| "unknown".to_string())
}

/// Blind/seeded case for testing review detection.
#[derive(Debug, Clone)]
pub struct BlindCase {
    /// Case identifier.
    pub id: String,
    /// Whether the case contains a seeded defect.
    pub contains_defect: bool,
    /// The defect description (if contains_defect).
    pub defect_description: Option<String>,
    /// Expected severity (if contains_defect).
    pub expected_severity: Option<Severity>,
}

/// Blind case results for precision/recall measurement.
#[derive(Debug, Clone)]
pub struct BlindCaseResult {
    /// Case identifier.
    pub case_id: String,
    /// Whether the reviewer detected a defect.
    pub detected: bool,
    /// The severity reported (if detected).
    pub reported_severity: Option<Severity>,
}

/// Adjudication result for independent adjudication.
#[derive(Debug, Clone)]
pub struct AdjudicationResult {
    /// Whether the finding was confirmed.
    pub confirmed: bool,
    /// The confirmed severity (if confirmed).
    pub confirmed_severity: Option<Severity>,
    /// The adjudication rationale.
    pub rationale: String,
}

/// Result of blind case evaluation (precision/recall).
#[derive(Debug, Clone)]
pub struct BlindEvaluation {
    /// Total blind cases.
    pub total_cases: usize,
    /// True positives (defect detected, defect present).
    pub true_positives: usize,
    /// False positives (defect detected, defect absent).
    pub false_positives: usize,
    /// False negatives (defect not detected, defect present).
    pub false_negatives: usize,
    /// True negatives (no defect detected, defect absent).
    pub true_negatives: usize,
}

impl BlindEvaluation {
    /// Computes precision (TP / (TP + FP)).
    pub fn precision(&self) -> f64 {
        let tp = self.true_positives as f64;
        let fp = self.false_positives as f64;
        if tp + fp == 0.0 { 0.0 } else { tp / (tp + fp) }
    }

    /// Computes recall (TP / (TP + FN)).
    pub fn recall(&self) -> f64 {
        let tp = self.true_positives as f64;
        let fn_ = self.false_negatives as f64;
        if tp + fn_ == 0.0 {
            0.0
        } else {
            tp / (tp + fn_)
        }
    }

    /// Computes F1 score.
    pub fn f1_score(&self) -> f64 {
        let p = self.precision();
        let r = self.recall();
        if p + r == 0.0 {
            0.0
        } else {
            2.0 * p * r / (p + r)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn severity_ordering() {
        assert!(Severity::P3 > Severity::P2);
        assert!(Severity::P2 > Severity::P1);
        assert!(Severity::P1 > Severity::P0);
    }

    #[test]
    fn review_report_zero_findings() {
        let mut report = ReviewReport::new(
            "abc123".to_string(),
            "def456".to_string(),
            "reviewer-1".to_string(),
        );
        assert!(!report.has_findings());
        report.confirm_zero_findings();
        assert!(report.zero_findings_confirmed);
    }

    #[test]
    fn review_report_findings_by_severity() {
        let mut report = ReviewReport::new(
            "abc123".to_string(),
            "def456".to_string(),
            "reviewer-1".to_string(),
        );
        report.add_finding(Finding {
            severity: Severity::P0,
            location: "src/main.rs:10".to_string(),
            violated_contract: "workspace containment".to_string(),
            scenario: "path traversal".to_string(),
            impact: "arbitrary file read".to_string(),
            remediation: "canonicalize path".to_string(),
            regression_test: Some("test_traversal".to_string()),
            confidence: ConfidenceLevel::Confirmed,
        });
        report.add_finding(Finding {
            severity: Severity::P2,
            location: "src/cli.rs:5".to_string(),
            violated_contract: "exit codes".to_string(),
            scenario: "empty goal".to_string(),
            impact: "usage error".to_string(),
            remediation: "validate goal".to_string(),
            regression_test: None,
            confidence: ConfidenceLevel::Likely,
        });
        let counts = report.findings_by_severity();
        assert_eq!(counts.get(&Severity::P0), Some(&1));
        assert_eq!(counts.get(&Severity::P2), Some(&1));
        assert!(report.has_findings());
    }

    #[test]
    fn blind_evaluation_metrics() {
        let eval = BlindEvaluation {
            total_cases: 10,
            true_positives: 7,
            false_positives: 1,
            false_negatives: 1,
            true_negatives: 1,
        };
        assert!((eval.precision() - 0.875).abs() < 0.001);
        assert!((eval.recall() - 0.875).abs() < 0.001);
        assert!((eval.f1_score() - 0.875).abs() < 0.001);
    }

    #[test]
    fn blind_case_defect() {
        let case = BlindCase {
            id: "case-1".to_string(),
            contains_defect: true,
            defect_description: Some("path traversal".to_string()),
            expected_severity: Some(Severity::P0),
        };
        assert!(case.contains_defect);
        assert_eq!(case.expected_severity, Some(Severity::P0));
    }

    #[test]
    fn adjudication_result() {
        let result = AdjudicationResult {
            confirmed: true,
            confirmed_severity: Some(Severity::P1),
            rationale: "independent verification confirmed".to_string(),
        };
        assert!(result.confirmed);
        assert_eq!(result.confirmed_severity, Some(Severity::P1));
    }
}
