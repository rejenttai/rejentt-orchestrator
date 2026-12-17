//! Conformance test harness for Rejentt Orchestrator.
//!
//! Provides differential testing infrastructure for behavioral parity
//! verification against the pinned Symphony reference (commit
//! be10a1b79df723d6d7612b5651c8522704dafb2e). Includes mock fixtures,
//! trace capture, normalization, and comparison utilities.
//! Safe Rust by default; all external inputs produce typed errors.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

/// Pinned reference commit for conformance.
pub const REFERENCE_COMMIT: &str = "be10a1b79df723d6d7612b5651c8522704dafb2e";

/// Normalized trace event for differential comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    /// Event sequence number.
    pub seq: u64,
    /// Event type identifier.
    pub kind: String,
    /// Timestamp in nanoseconds since test start (normalized).
    pub timestamp_ns: u64,
    /// Task/thread identifier.
    pub task_id: u64,
    /// Turn identifier (if applicable).
    pub turn_id: Option<u64>,
    /// Structured payload (JSON).
    pub payload: serde_json::Value,
}

/// Normalized execution trace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionTrace {
    /// Trace metadata.
    pub metadata: TraceMetadata,
    /// Ordered sequence of events.
    pub events: Vec<TraceEvent>,
}

/// Trace metadata for reproducibility.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceMetadata {
    /// Reference SPEC version.
    pub spec_version: String,
    /// Reference commit SHA.
    pub reference_commit: String,
    /// Product commit SHA.
    pub product_commit: String,
    /// Toolchain version.
    pub toolchain: String,
    /// Test fixture identifier.
    pub fixture_id: String,
    /// Test started timestamp (UTC).
    pub started_at: String,
    /// Total events recorded.
    pub total_events: usize,
}

/// Differential comparison result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DifferentialResult {
    /// Whether traces are equivalent (modulo approved deviations).
    pub equivalent: bool,
    /// Events present in product but not in reference.
    pub extra_events: Vec<TraceEvent>,
    /// Events present in reference but not in product.
    pub missing_events: Vec<TraceEvent>,
    /// Events with mismatched payloads.
    pub mismatched_events: Vec<MismatchDetail>,
    /// Approved deviations applied.
    pub approved_deviations: Vec<String>,
    /// Summary statistics.
    pub summary: DifferentialSummary,
}

/// Detail of a mismatched event pair.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MismatchDetail {
    /// Sequence number in product trace.
    pub product_seq: u64,
    /// Sequence number in reference trace.
    pub reference_seq: u64,
    /// Event kind.
    pub kind: String,
    /// Field path where mismatch occurred.
    pub field: String,
    /// Product value.
    pub product_value: serde_json::Value,
    /// Reference value.
    pub reference_value: serde_json::Value,
}

/// Summary statistics for differential comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DifferentialSummary {
    /// Total events in product trace.
    pub product_events: usize,
    /// Total events in reference trace.
    pub reference_events: usize,
    /// Number of matching events.
    pub matched: usize,
    /// Number of extra events in product.
    pub extra: usize,
    /// Number of missing events in product.
    pub missing: usize,
    /// Number of mismatched events.
    pub mismatched: usize,
}

/// Typed error for conformance harness.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConformanceError {
    /// Fixture not found.
    FixtureNotFound { fixture_id: String },
    /// Trace capture failed.
    CaptureFailed { reason: String },
    /// Trace normalization failed.
    NormalizationFailed { reason: String },
    /// Comparison failed.
    ComparisonFailed { reason: String },
    /// Serialization error.
    SerializationError { source: String },
}

impl std::fmt::Display for ConformanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConformanceError::FixtureNotFound { fixture_id } => {
                write!(f, "fixture not found: {fixture_id}")
            }
            ConformanceError::CaptureFailed { reason } => {
                write!(f, "trace capture failed: {reason}")
            }
            ConformanceError::NormalizationFailed { reason } => {
                write!(f, "normalization failed: {reason}")
            }
            ConformanceError::ComparisonFailed { reason } => {
                write!(f, "comparison failed: {reason}")
            }
            ConformanceError::SerializationError { source } => {
                write!(f, "serialization error: {source}")
            }
        }
    }
}

impl std::error::Error for ConformanceError {}

/// Captures an execution trace from a test run.
pub struct TraceCapture {
    events: Vec<TraceEvent>,
    seq: u64,
    start_time: std::time::Instant,
}

impl Default for TraceCapture {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceCapture {
    pub fn new() -> Self {
        Self {
            events: Vec::new(),
            seq: 0,
            start_time: std::time::Instant::now(),
        }
    }

    /// Records an event with the given kind and payload.
    pub fn record(
        &mut self,
        kind: impl Into<String>,
        task_id: u64,
        turn_id: Option<u64>,
        payload: serde_json::Value,
    ) {
        let timestamp_ns = self.start_time.elapsed().as_nanos() as u64;
        self.seq += 1;
        self.events.push(TraceEvent {
            seq: self.seq,
            kind: kind.into(),
            timestamp_ns,
            task_id,
            turn_id,
            payload,
        });
    }

    /// Returns the captured trace.
    pub fn finish(self) -> Vec<TraceEvent> {
        self.events
    }
}

/// Normalizes a raw trace for deterministic comparison.
///
/// Applies: timestamp zeroing, ID remapping, non-deterministic field stripping,
/// event ordering normalization.
pub fn normalize_trace(raw: Vec<TraceEvent>) -> Result<Vec<TraceEvent>, ConformanceError> {
    let mut normalized = raw;

    // Deterministically remap task/turn identifiers to ordinal values while
    // preserving identity relationships. Distinct raw identifiers always map
    // to distinct normalized identifiers; turn identifiers are scoped per task.
    let mut task_ids: HashMap<u64, u64> = HashMap::new();
    let mut next_task_id: u64 = 1;
    let mut turn_ids: HashMap<(u64, u64), u64> = HashMap::new();
    let mut next_turn_ids: HashMap<u64, u64> = HashMap::new();

    for event in &mut normalized {
        let raw_task = event.task_id;
        let mapped_task = match task_ids.get(&raw_task) {
            Some(id) => *id,
            None => {
                let id = next_task_id;
                next_task_id += 1;
                task_ids.insert(raw_task, id);
                next_turn_ids.insert(raw_task, 1);
                id
            }
        };
        event.task_id = mapped_task;

        if let Some(raw_turn) = event.turn_id {
            let key = (raw_task, raw_turn);
            let mapped_turn = match turn_ids.get(&key) {
                Some(id) => *id,
                None => {
                    let id = next_turn_ids.get(&raw_task).copied().unwrap_or(1);
                    next_turn_ids.insert(raw_task, id + 1);
                    turn_ids.insert(key, id);
                    id
                }
            };
            event.turn_id = Some(mapped_turn);
        }
    }

    // Sort by (task_id, seq) so per-task causal order is preserved across turns
    normalized.sort_by(|a, b| a.task_id.cmp(&b.task_id).then_with(|| a.seq.cmp(&b.seq)));

    // Re-sequence after sorting
    for (i, event) in normalized.iter_mut().enumerate() {
        event.seq = (i + 1) as u64;
        event.timestamp_ns = 0; // Zero timestamps for deterministic comparison
    }

    // Strip known non-deterministic fields from payloads
    for event in &mut normalized {
        strip_nondeterministic(&mut event.payload);
    }

    Ok(normalized)
}

/// Recursively strips non-deterministic fields from JSON payload.
fn strip_nondeterministic(value: &mut serde_json::Value) {
    if let serde_json::Value::Object(map) = value {
        // Remove timestamp fields
        map.remove("timestamp");
        map.remove("timestamp_ns");
        map.remove("started_at");
        map.remove("duration_ms");
        map.remove("duration_ns");
        // Remove UUIDs
        map.remove("uuid");
        map.remove("request_id");
        map.remove("trace_id");
        // Recurse into nested objects/arrays
        for v in map.values_mut() {
            strip_nondeterministic(v);
        }
    } else if let serde_json::Value::Array(arr) = value {
        for v in arr.iter_mut() {
            strip_nondeterministic(v);
        }
    }
}

/// Compares two normalized traces for differential analysis.
pub fn compare_traces(
    product: Vec<TraceEvent>,
    reference: Vec<TraceEvent>,
    approved_deviations: &[String],
) -> Result<DifferentialResult, ConformanceError> {
    // Group events into ordered per-task streams. Turn identity is compared as
    // event data so causal ordering is preserved across turn boundaries.
    let mut product_streams: BTreeMap<u64, Vec<TraceEvent>> = BTreeMap::new();
    for event in product {
        product_streams
            .entry(event.task_id)
            .or_default()
            .push(event);
    }
    let mut reference_streams: BTreeMap<u64, Vec<TraceEvent>> = BTreeMap::new();
    for event in reference {
        reference_streams
            .entry(event.task_id)
            .or_default()
            .push(event);
    }

    let mut task_ids: Vec<u64> = product_streams
        .keys()
        .chain(reference_streams.keys())
        .copied()
        .collect();
    task_ids.sort_unstable();
    task_ids.dedup();

    let mut extra_events = Vec::new();
    let mut missing_events = Vec::new();
    let mut mismatched_events = Vec::new();
    let mut matched = 0usize;

    for task_id in task_ids {
        let product_events = product_streams.remove(&task_id).unwrap_or_default();
        let reference_events = reference_streams.remove(&task_id).unwrap_or_default();
        let n = product_events.len();
        let m = reference_events.len();

        // Order-preserving LCS alignment on event kind.
        let mut lcs = vec![vec![0usize; m + 1]; n + 1];
        let mut i = n;
        while i > 0 {
            i -= 1;
            let mut j = m;
            while j > 0 {
                j -= 1;
                lcs[i][j] = if product_events[i].kind == reference_events[j].kind {
                    1 + lcs[i + 1][j + 1]
                } else {
                    lcs[i + 1][j].max(lcs[i][j + 1])
                };
            }
        }

        let (mut i, mut j) = (0usize, 0usize);
        while i < n && j < m {
            if product_events[i].kind == reference_events[j].kind
                && lcs[i][j] == 1 + lcs[i + 1][j + 1]
            {
                let prod_event = &product_events[i];
                let ref_event = &reference_events[j];
                if prod_event.turn_id != ref_event.turn_id {
                    mismatched_events.push(MismatchDetail {
                        product_seq: prod_event.seq,
                        reference_seq: ref_event.seq,
                        kind: prod_event.kind.clone(),
                        field: "turn_id".to_string(),
                        product_value: serde_json::json!(prod_event.turn_id),
                        reference_value: serde_json::json!(ref_event.turn_id),
                    });
                } else if !payloads_equivalent(
                    &prod_event.payload,
                    &ref_event.payload,
                    approved_deviations,
                ) {
                    mismatched_events.push(MismatchDetail {
                        product_seq: prod_event.seq,
                        reference_seq: ref_event.seq,
                        kind: prod_event.kind.clone(),
                        field: "payload".to_string(),
                        product_value: prod_event.payload.clone(),
                        reference_value: ref_event.payload.clone(),
                    });
                } else {
                    matched += 1;
                }
                i += 1;
                j += 1;
            } else if lcs[i + 1][j] >= lcs[i][j + 1] {
                extra_events.push(product_events[i].clone());
                i += 1;
            } else {
                missing_events.push(reference_events[j].clone());
                j += 1;
            }
        }
        while i < n {
            extra_events.push(product_events[i].clone());
            i += 1;
        }
        while j < m {
            missing_events.push(reference_events[j].clone());
            j += 1;
        }
    }

    let extra_count = extra_events.len();
    let missing_count = missing_events.len();
    let mismatched_count = mismatched_events.len();
    let product_events_count = extra_count + matched + mismatched_count;
    let reference_events_count = missing_count + matched + mismatched_count;

    let equivalent = extra_count == 0 && missing_count == 0 && mismatched_count == 0;

    Ok(DifferentialResult {
        equivalent,
        extra_events,
        missing_events,
        mismatched_events,
        approved_deviations: approved_deviations.to_vec(),
        summary: DifferentialSummary {
            product_events: product_events_count,
            reference_events: reference_events_count,
            matched,
            extra: extra_count,
            missing: missing_count,
            mismatched: mismatched_count,
        },
    })
}

/// Checks if two payloads are equivalent modulo approved deviations.
fn payloads_equivalent(
    a: &serde_json::Value,
    b: &serde_json::Value,
    _deviations: &[String],
) -> bool {
    // Simplified: exact equality after normalization
    a == b
}

/// Mock fixture loader for conformance tests.
pub struct FixtureLoader {
    base_path: PathBuf,
}

impl FixtureLoader {
    pub fn new(base_path: PathBuf) -> Self {
        Self { base_path }
    }

    /// Loads a fixture by ID.
    pub fn load_fixture(&self, fixture_id: &str) -> Result<serde_json::Value, ConformanceError> {
        let path = self.base_path.join(format!("{fixture_id}.json"));
        if !path.exists() {
            return Err(ConformanceError::FixtureNotFound {
                fixture_id: fixture_id.to_string(),
            });
        }
        let content =
            std::fs::read_to_string(&path).map_err(|e| ConformanceError::CaptureFailed {
                reason: e.to_string(),
            })?;
        serde_json::from_str(&content).map_err(|e| ConformanceError::SerializationError {
            source: e.to_string(),
        })
    }

    /// Saves a fixture for future runs.
    pub fn save_fixture(
        &self,
        fixture_id: &str,
        data: &serde_json::Value,
    ) -> Result<(), ConformanceError> {
        std::fs::create_dir_all(&self.base_path).map_err(|e| ConformanceError::CaptureFailed {
            reason: e.to_string(),
        })?;
        let path = self.base_path.join(format!("{fixture_id}.json"));
        let content = serde_json::to_string_pretty(data).map_err(|e| {
            ConformanceError::SerializationError {
                source: e.to_string(),
            }
        })?;
        std::fs::write(&path, content).map_err(|e| ConformanceError::CaptureFailed {
            reason: e.to_string(),
        })
    }
}

/// Runs a conformance test and produces a differential result.
pub fn run_conformance_test(
    _fixture_id: &str,
    product_runner: impl FnOnce() -> Result<Vec<TraceEvent>, ConformanceError>,
    reference_trace: Vec<TraceEvent>,
    approved_deviations: &[String],
) -> Result<DifferentialResult, ConformanceError> {
    let product_trace = product_runner()?;
    let normalized_product = normalize_trace(product_trace)?;
    let normalized_reference = normalize_trace(reference_trace)?;

    compare_traces(
        normalized_product,
        normalized_reference,
        approved_deviations,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_capture_records_sequential_events() {
        let mut capture = TraceCapture::new();
        capture.record(
            "task_started",
            1,
            Some(1),
            serde_json::json!({"action": "read"}),
        );
        capture.record(
            "tool_invoked",
            1,
            Some(1),
            serde_json::json!({"tool": "read"}),
        );
        capture.record(
            "task_completed",
            1,
            Some(1),
            serde_json::json!({"result": "ok"}),
        );

        let events = capture.finish();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].seq, 1);
        assert_eq!(events[1].seq, 2);
        assert_eq!(events[2].seq, 3);
    }

    #[test]
    fn normalize_trace_zeros_timestamps_and_resequences() {
        let raw = vec![
            TraceEvent {
                seq: 5,
                kind: "a".to_string(),
                timestamp_ns: 12345,
                task_id: 1,
                turn_id: Some(1),
                payload: serde_json::json!({"data": 1}),
            },
            TraceEvent {
                seq: 2,
                kind: "b".to_string(),
                timestamp_ns: 67890,
                task_id: 1,
                turn_id: Some(1),
                payload: serde_json::json!({"data": 2}),
            },
        ];

        let normalized = normalize_trace(raw).unwrap();
        assert_eq!(normalized[0].seq, 1);
        assert_eq!(normalized[1].seq, 2);
        assert_eq!(normalized[0].timestamp_ns, 0);
        assert_eq!(normalized[1].timestamp_ns, 0);
    }

    #[test]
    fn normalize_trace_strips_nondeterministic_fields() {
        let raw = vec![TraceEvent {
            seq: 1,
            kind: "test".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: None,
            payload: serde_json::json!({
                "data": "value",
                "timestamp": 12345,
                "uuid": "abc-123",
                "duration_ms": 100
            }),
        }];

        let normalized = normalize_trace(raw).unwrap();
        assert!(
            !normalized[0]
                .payload
                .as_object()
                .unwrap()
                .contains_key("timestamp")
        );
        assert!(
            !normalized[0]
                .payload
                .as_object()
                .unwrap()
                .contains_key("uuid")
        );
        assert!(
            !normalized[0]
                .payload
                .as_object()
                .unwrap()
                .contains_key("duration_ms")
        );
        assert!(normalized[0].payload.get("data").is_some());
    }

    #[test]
    fn compare_traces_identical() {
        let trace = vec![TraceEvent {
            seq: 1,
            kind: "test".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: Some(1),
            payload: serde_json::json!({"value": 42}),
        }];

        let result = compare_traces(trace.clone(), trace, &[]).unwrap();
        assert!(result.equivalent);
        assert_eq!(result.summary.matched, 1);
        assert_eq!(result.summary.extra, 0);
        assert_eq!(result.summary.missing, 0);
    }

    #[test]
    fn compare_traces_extra_event() {
        let product = vec![
            TraceEvent {
                seq: 1,
                kind: "a".to_string(),
                timestamp_ns: 0,
                task_id: 1,
                turn_id: None,
                payload: serde_json::json!({}),
            },
            TraceEvent {
                seq: 2,
                kind: "b".to_string(),
                timestamp_ns: 0,
                task_id: 1,
                turn_id: None,
                payload: serde_json::json!({}),
            },
        ];
        let reference = vec![TraceEvent {
            seq: 1,
            kind: "a".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: None,
            payload: serde_json::json!({}),
        }];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.extra, 1);
        assert_eq!(result.summary.missing, 0);
    }

    #[test]
    fn compare_traces_missing_event() {
        let product = vec![TraceEvent {
            seq: 1,
            kind: "a".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: None,
            payload: serde_json::json!({}),
        }];
        let reference = vec![
            TraceEvent {
                seq: 1,
                kind: "a".to_string(),
                timestamp_ns: 0,
                task_id: 1,
                turn_id: None,
                payload: serde_json::json!({}),
            },
            TraceEvent {
                seq: 2,
                kind: "b".to_string(),
                timestamp_ns: 0,
                task_id: 1,
                turn_id: None,
                payload: serde_json::json!({}),
            },
        ];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.extra, 0);
        assert_eq!(result.summary.missing, 1);
    }

    #[test]
    fn compare_traces_mismatched_payload() {
        let product = vec![TraceEvent {
            seq: 1,
            kind: "test".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: None,
            payload: serde_json::json!({"value": 1}),
        }];
        let reference = vec![TraceEvent {
            seq: 1,
            kind: "test".to_string(),
            timestamp_ns: 0,
            task_id: 1,
            turn_id: None,
            payload: serde_json::json!({"value": 2}),
        }];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.mismatched, 1);
        assert_eq!(result.mismatched_events[0].field, "payload");
    }

    #[test]
    fn fixture_loader_loads_json() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("test_fixture.json");
        std::fs::write(&path, r#"{"key": "value"}"#).unwrap();

        let loader = FixtureLoader::new(temp.path().to_path_buf());
        let result = loader.load_fixture("test_fixture").unwrap();
        assert_eq!(result.get("key"), Some(&serde_json::json!("value")));
    }

    #[test]
    fn fixture_loader_missing_fixture() {
        let temp = tempfile::tempdir().unwrap();
        let loader = FixtureLoader::new(temp.path().to_path_buf());
        let result = loader.load_fixture("nonexistent");
        assert!(matches!(
            result,
            Err(ConformanceError::FixtureNotFound { .. })
        ));
    }

    fn test_event(
        seq: u64,
        kind: &str,
        task_id: u64,
        turn_id: Option<u64>,
        value: u64,
    ) -> TraceEvent {
        TraceEvent {
            seq,
            kind: kind.to_string(),
            timestamp_ns: 0,
            task_id,
            turn_id,
            payload: serde_json::json!({"value": value}),
        }
    }

    #[test]
    fn compare_traces_repeated_events_match_in_forward_order() {
        let product = vec![
            test_event(1, "tool_invoked", 1, Some(1), 1),
            test_event(2, "tool_invoked", 1, Some(1), 2),
        ];
        let reference = product.clone();

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(result.equivalent);
        assert_eq!(result.summary.matched, 2);
        assert_eq!(result.summary.mismatched, 0);
    }

    #[test]
    fn compare_traces_repeated_events_reversed_order_mismatch() {
        let product = vec![
            test_event(1, "tool_invoked", 1, Some(1), 2),
            test_event(2, "tool_invoked", 1, Some(1), 1),
        ];
        let reference = vec![
            test_event(1, "tool_invoked", 1, Some(1), 1),
            test_event(2, "tool_invoked", 1, Some(1), 2),
        ];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.matched, 0);
        assert_eq!(result.summary.mismatched, 2);
    }

    #[test]
    fn compare_traces_reversed_lifecycle_order_mismatch() {
        let product = vec![
            test_event(1, "task_completed", 1, Some(1), 1),
            test_event(2, "task_started", 1, Some(1), 1),
        ];
        let reference = vec![
            test_event(1, "task_started", 1, Some(1), 1),
            test_event(2, "task_completed", 1, Some(1), 1),
        ];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.matched, 1);
        assert_eq!(result.summary.extra, 1);
        assert_eq!(result.summary.missing, 1);
    }

    #[test]
    fn compare_traces_cross_turn_order_is_preserved() {
        let reference_raw = vec![
            test_event(1, "task_started", 1, None, 1),
            test_event(2, "tool_invoked", 1, Some(1), 1),
            test_event(3, "task_completed", 1, None, 1),
        ];
        let product_raw = vec![
            test_event(1, "task_started", 1, None, 1),
            test_event(2, "task_completed", 1, None, 1),
            test_event(3, "tool_invoked", 1, Some(1), 1),
        ];

        let product = normalize_trace(product_raw).unwrap();
        let reference = normalize_trace(reference_raw).unwrap();
        assert_eq!(product[1].kind, "task_completed");
        assert_eq!(reference[1].kind, "tool_invoked");

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
    }

    #[test]
    fn compare_traces_inserted_event_reports_only_extra() {
        let product = vec![
            test_event(1, "extra_event", 1, Some(1), 1),
            test_event(2, "task_started", 1, Some(1), 1),
            test_event(3, "task_completed", 1, Some(1), 1),
        ];
        let reference = vec![
            test_event(1, "task_started", 1, Some(1), 1),
            test_event(2, "task_completed", 1, Some(1), 1),
        ];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.matched, 2);
        assert_eq!(result.summary.extra, 1);
        assert_eq!(result.summary.missing, 0);
        assert_eq!(result.summary.mismatched, 0);
        assert_eq!(result.extra_events[0].kind, "extra_event");
    }

    #[test]
    fn compare_traces_deleted_event_reports_only_missing() {
        let product = vec![
            test_event(1, "task_started", 1, Some(1), 1),
            test_event(2, "task_completed", 1, Some(1), 1),
        ];
        let reference = vec![
            test_event(1, "missing_event", 1, Some(1), 1),
            test_event(2, "task_started", 1, Some(1), 1),
            test_event(3, "task_completed", 1, Some(1), 1),
        ];

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(!result.equivalent);
        assert_eq!(result.summary.matched, 2);
        assert_eq!(result.summary.extra, 0);
        assert_eq!(result.summary.missing, 1);
        assert_eq!(result.summary.mismatched, 0);
        assert_eq!(result.missing_events[0].kind, "missing_event");
    }

    #[test]
    fn normalize_trace_remaps_ids_for_equivalent_traces() {
        let product_raw = vec![test_event(10, "task_started", 7, Some(9), 1)];
        let reference_raw = vec![test_event(3, "task_started", 1, Some(1), 1)];

        let product = normalize_trace(product_raw).unwrap();
        let reference = normalize_trace(reference_raw).unwrap();
        assert_eq!(product[0].task_id, 1);
        assert_eq!(product[0].turn_id, Some(1));
        assert_eq!(product, reference);

        let result = compare_traces(product, reference, &[]).unwrap();
        assert!(result.equivalent);
    }

    #[test]
    fn normalize_trace_preserves_distinct_identities() {
        let raw = vec![
            test_event(1, "task_started", 7, Some(9), 1),
            test_event(2, "task_started", 42, Some(3), 1),
            test_event(3, "task_completed", 7, Some(11), 1),
        ];

        let normalized = normalize_trace(raw).unwrap();
        let task_ids: std::collections::HashSet<u64> =
            normalized.iter().map(|event| event.task_id).collect();
        assert_eq!(task_ids.len(), 2);

        let first_task_turns: std::collections::HashSet<Option<u64>> = normalized
            .iter()
            .filter(|event| event.task_id == 1)
            .map(|event| event.turn_id)
            .collect();
        assert_eq!(first_task_turns.len(), 2);

        let merged = vec![
            test_event(1, "task_started", 1, Some(1), 1),
            test_event(2, "task_started", 1, Some(1), 1),
            test_event(3, "task_completed", 1, Some(1), 1),
        ];
        let result = compare_traces(merged, normalized, &[]).unwrap();
        assert!(!result.equivalent);
    }
}
