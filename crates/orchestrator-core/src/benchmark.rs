//! Benchmark harness for Rejentt Orchestrator (F8).
//!
//! Provides latency/cost measurement, precision/recall and false-positive
//! tracking for deep review and benchmark work. Safe Rust by default; all
//! external inputs produce typed errors, never panics.

use std::time::{Duration, Instant};

/// Result of a single benchmark run.
#[derive(Debug, Clone, PartialEq)]
pub struct BenchmarkResult {
    /// Name of the benchmark.
    pub name: String,
    /// Wall-clock latency.
    pub latency: Duration,
    /// CPU time used (approximate).
    pub cpu_time: Duration,
    /// Estimated cost (e.g. tokens, API credits).
    pub estimated_cost: f64,
    /// Throughput (operations per second).
    pub throughput_ops_per_sec: f64,
    /// Number of operations measured.
    pub operations: u64,
    /// Number of measured operations that returned an error.
    pub operation_errors: u64,
    /// Number of measured iterations that exceeded the iteration timeout.
    pub timeout_errors: u64,
    /// Total errors during benchmark (`operation_errors + timeout_errors`).
    pub errors: u64,
    /// Custom measurements (name -> value).
    pub measurements: Vec<(String, f64)>,
}

impl BenchmarkResult {
    /// Creates a new benchmark result.
    pub fn new(name: String, operations: u64) -> Self {
        Self {
            name,
            latency: Duration::ZERO,
            cpu_time: Duration::ZERO,
            estimated_cost: 0.0,
            throughput_ops_per_sec: 0.0,
            operations,
            operation_errors: 0,
            timeout_errors: 0,
            errors: 0,
            measurements: Vec::new(),
        }
    }

    /// Sets the measured latency.
    pub fn with_latency(mut self, latency: Duration) -> Self {
        self.latency = latency;
        self.throughput_ops_per_sec = if latency.as_secs_f64() > 0.0 {
            self.operations as f64 / latency.as_secs_f64()
        } else {
            0.0
        };
        self
    }

    /// Adds a custom measurement.
    pub fn add_measurement(mut self, name: &str, value: f64) -> Self {
        self.measurements.push((name.to_string(), value));
        self
    }

    /// Returns the average latency per operation.
    pub fn avg_latency_per_op(&self) -> Duration {
        if self.operations == 0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64(self.latency.as_secs_f64() / self.operations as f64)
        }
    }
}

/// Benchmark harness: runs a function repeatedly and measures latency/cost.
pub struct BenchmarkHarness {
    /// Number of warmup iterations.
    pub warmup_iterations: u64,
    /// Number of measured iterations.
    pub measured_iterations: u64,
    /// Timeout per iteration.
    pub iteration_timeout: Duration,
}

impl Default for BenchmarkHarness {
    fn default() -> Self {
        Self {
            warmup_iterations: 5,
            measured_iterations: 100,
            iteration_timeout: Duration::from_secs(30),
        }
    }
}

impl BenchmarkHarness {
    /// Creates a new benchmark harness with default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Runs a fallible benchmark function F repeatedly and returns the result.
    ///
    /// The function F receives the iteration index and returns a `Result`
    /// describing whether the operation succeeded. Both operation errors and
    /// timeout overruns are counted separately in the returned result.
    pub fn run<F, T, E>(&self, name: String, mut f: F) -> BenchmarkResult
    where
        F: FnMut(u64) -> Result<T, E>,
    {
        self.measure(name, |i| f(i).is_ok())
    }

    /// Runs an infallible benchmark function F repeatedly and returns the
    /// result.
    ///
    /// The function F receives the iteration index and returns the value
    /// produced by the operation. Timeout overruns are still counted.
    pub fn run_infallible<F, R>(&self, name: String, mut f: F) -> BenchmarkResult
    where
        F: FnMut(u64) -> R,
    {
        self.measure(name, |i| {
            let _ = f(i);
            true
        })
    }

    fn measure<F>(&self, name: String, mut f: F) -> BenchmarkResult
    where
        F: FnMut(u64) -> bool,
    {
        let mut result = BenchmarkResult::new(name, self.measured_iterations);

        // Warmup iterations (discarded).
        for i in 0..self.warmup_iterations {
            let _ = f(i);
        }

        // Measured iterations.
        let mut total_latency = Duration::ZERO;
        let mut operation_errors = 0u64;
        let mut timeout_errors = 0u64;
        for i in 0..self.measured_iterations {
            let start = Instant::now();
            let succeeded = f(i);
            let elapsed = start.elapsed();
            total_latency += elapsed;

            if !succeeded {
                operation_errors += 1;
            }
            if elapsed > self.iteration_timeout {
                timeout_errors += 1;
            }
        }

        result.latency = total_latency;
        result.operation_errors = operation_errors;
        result.timeout_errors = timeout_errors;
        result.errors = operation_errors.saturating_add(timeout_errors);
        result.throughput_ops_per_sec = if total_latency.as_secs_f64() > 0.0 {
            self.measured_iterations as f64 / total_latency.as_secs_f64()
        } else {
            0.0
        };

        result
    }

    /// Runs a fallible benchmark with pre/post hooks for setup/teardown.
    pub fn run_with_hooks<F, T, E, Setup, Teardown>(
        &self,
        name: String,
        mut setup: Setup,
        f: F,
        mut teardown: Teardown,
    ) -> BenchmarkResult
    where
        F: FnMut(u64) -> Result<T, E>,
        Setup: FnMut(),
        Teardown: FnMut(),
    {
        setup();
        let result = self.run(name, f);
        teardown();
        result
    }
}

/// Latency/cost measurement summary across multiple benchmark runs.
#[derive(Debug, Clone, Default)]
pub struct BenchmarkSummary {
    /// Total runs.
    pub runs: usize,
    /// Total latency across all runs.
    pub total_latency: Duration,
    /// Minimum latency observed.
    pub min_latency: Option<Duration>,
    /// Maximum latency observed.
    pub max_latency: Option<Duration>,
    /// Total estimated cost.
    pub total_estimated_cost: f64,
}

impl BenchmarkSummary {
    /// Adds a benchmark result to the summary.
    pub fn add(&mut self, result: &BenchmarkResult) {
        self.runs += 1;
        self.total_latency += result.latency;
        self.total_estimated_cost += result.estimated_cost;
        self.min_latency = Some(
            self.min_latency
                .unwrap_or(result.latency)
                .min(result.latency),
        );
        self.max_latency = Some(
            self.max_latency
                .unwrap_or(result.latency)
                .max(result.latency),
        );
    }

    /// Returns the average latency.
    pub fn avg_latency(&self) -> Duration {
        if self.runs == 0 {
            Duration::ZERO
        } else {
            self.total_latency / self.runs as u32
        }
    }
}

/// Latency/cost measurement for a single operation (RAII-style).
pub struct LatencyMeasurement {
    start: Instant,
    name: String,
}

impl LatencyMeasurement {
    /// Starts measuring latency for the given operation name.
    pub fn start(name: &str) -> Self {
        Self {
            start: Instant::now(),
            name: name.to_string(),
        }
    }

    /// Stops measurement and returns the elapsed duration.
    pub fn stop(self) -> Duration {
        self.start.elapsed()
    }

    /// Returns the name of the measured operation.
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn benchmark_result_average_latency() {
        let mut result = BenchmarkResult::new("test".to_string(), 100);
        result = result.with_latency(Duration::from_millis(1000));
        assert_eq!(result.avg_latency_per_op(), Duration::from_millis(10));
    }

    #[test]
    fn benchmark_result_throughput() {
        let mut result = BenchmarkResult::new("test".to_string(), 1000);
        result = result.with_latency(Duration::from_secs(2));
        assert!((result.throughput_ops_per_sec - 500.0).abs() < 0.001);
    }

    #[test]
    fn benchmark_harness_runs() {
        let harness = BenchmarkHarness::new();
        let result = harness.run("add".to_string(), |i| Ok::<u64, ()>(i + 1));
        assert_eq!(result.operations, 100);
        assert_eq!(result.errors, 0);
        assert!(result.latency > Duration::ZERO);
        assert!(result.throughput_ops_per_sec > 0.0);
    }

    #[test]
    fn benchmark_harness_counts_all_operation_errors() {
        let mut harness = BenchmarkHarness::new();
        harness.warmup_iterations = 0;
        harness.measured_iterations = 3;
        let result = harness.run("failing".to_string(), |_| Err::<(), &str>("boom"));
        assert_eq!(result.operations, 3);
        assert_eq!(result.operation_errors, 3);
        assert_eq!(result.timeout_errors, 0);
        assert_eq!(result.errors, 3);
    }

    #[test]
    fn benchmark_harness_counts_timeout_errors_separately() {
        let mut harness = BenchmarkHarness::new();
        harness.warmup_iterations = 0;
        harness.measured_iterations = 1;
        harness.iteration_timeout = Duration::ZERO;
        let result = harness.run_infallible("slow".to_string(), |_| {
            std::thread::sleep(Duration::from_millis(1));
        });
        assert_eq!(result.operation_errors, 0);
        assert_eq!(result.timeout_errors, 1);
        assert_eq!(result.errors, 1);
    }

    #[test]
    fn benchmark_summary() {
        let mut summary = BenchmarkSummary::default();
        let mut r1 = BenchmarkResult::new("a".to_string(), 10);
        r1 = r1.with_latency(Duration::from_millis(100));
        let mut r2 = BenchmarkResult::new("b".to_string(), 10);
        r2 = r2.with_latency(Duration::from_millis(200));
        summary.add(&r1);
        summary.add(&r2);
        assert_eq!(summary.runs, 2);
        assert_eq!(summary.total_latency, Duration::from_millis(300));
        assert_eq!(summary.min_latency, Some(Duration::from_millis(100)));
        assert_eq!(summary.max_latency, Some(Duration::from_millis(200)));
        assert_eq!(summary.avg_latency(), Duration::from_millis(150));
    }

    #[test]
    fn latency_measurement() {
        let m = LatencyMeasurement::start("op");
        assert_eq!(m.name(), "op");
        let elapsed = m.stop();
        assert!(elapsed >= Duration::ZERO);
    }
}
