// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Smart NameServer selection based on latency and health metrics.
//!
//! This module provides intelligent nameserver selection to replace simple round-robin,
//! improving performance by routing to the fastest and healthiest nameservers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use cheetah_string::CheetahString;
use parking_lot::RwLock;

/// Tracks latency metrics for nameservers to enable smart selection.
///
/// # Architecture
///
/// ```text
/// ┌─────────────────────────────────────────┐
/// │         LatencyTracker                  │
/// ├─────────────────────────────────────────┤
/// │  addr -> LatencyMetrics                 │
/// │  ├─ recent_latencies: Vec<u64>          │
/// │  ├─ p50: Duration                       │
/// │  ├─ p99: Duration                       │
/// │  └─ consecutive_errors: u32             │
/// └─────────────────────────────────────────┘
/// ```
///
/// # Performance
///
/// - **Lock**: RwLock for read-heavy workload (selection > recording)
/// - Each NameServer retains up to 100 successful latency samples in microseconds.
/// - A successful update removes the oldest sample on overflow, then sorts a copy
///   to compute P50 and P99. For `w` retained samples this takes `O(w log w)` time
///   in the worst case and `O(w)` temporary space.
/// - **Select**: O(N) where N = nameserver count (typically <10)
#[derive(Clone)]
pub struct LatencyTracker {
    metrics: Arc<RwLock<HashMap<CheetahString, LatencyMetrics>>>,
}

/// Per-nameserver latency and health metrics.
#[derive(Debug, Clone)]
struct LatencyMetrics {
    /// Rolling window of recent request latencies (microseconds)
    recent_latencies: Vec<u64>,

    /// Maximum samples to keep (older samples dropped)
    max_samples: usize,

    /// P50 latency (median)
    p50: Duration,

    /// P99 latency (99th percentile)
    p99: Duration,

    /// Consecutive error count (resets on success)
    consecutive_errors: u32,

    /// Total request count
    total_requests: u64,

    /// Last update timestamp
    last_update: Instant,
}

impl LatencyMetrics {
    fn new(max_samples: usize) -> Self {
        Self {
            recent_latencies: Vec::with_capacity(max_samples),
            max_samples,
            p50: Duration::from_millis(0),
            p99: Duration::from_millis(0),
            consecutive_errors: 0,
            total_requests: 0,
            last_update: Instant::now(),
        }
    }

    /// Records a successful request latency.
    fn record_success(&mut self, latency: Duration) {
        // Add new sample
        self.recent_latencies.push(latency.as_micros() as u64);

        // Keep window size bounded
        if self.recent_latencies.len() > self.max_samples {
            self.recent_latencies.remove(0);
        }

        // Recalculate percentiles
        self.update_percentiles();

        // Reset error counter on success
        self.consecutive_errors = 0;
        self.total_requests += 1;
        self.last_update = Instant::now();
    }

    /// Records a failed request.
    fn record_error(&mut self) {
        self.consecutive_errors += 1;
        self.total_requests += 1;
        self.last_update = Instant::now();
    }

    /// Updates P50 and P99 based on current samples.
    fn update_percentiles(&mut self) {
        if self.recent_latencies.is_empty() {
            return;
        }

        // Sort for percentile calculation
        let mut sorted = self.recent_latencies.clone();
        sorted.sort_unstable();

        let len = sorted.len();

        // P50 (median)
        let p50_idx = len / 2;
        self.p50 = Duration::from_micros(sorted[p50_idx]);

        // P99
        let p99_idx = (len as f64 * 0.99).ceil() as usize - 1;
        self.p99 = Duration::from_micros(sorted[p99_idx.min(len - 1)]);
    }

    /// Calculates a score for nameserver selection (lower is better).
    ///
    /// # Scoring Formula
    ///
    /// ```text
    /// score = p99_latency_ms + (consecutive_errors * 100)
    /// ```
    ///
    /// This heavily penalizes failing nameservers while preferring low-latency ones.
    fn score(&self) -> u64 {
        let latency_penalty = self.p99.as_millis() as u64;
        let error_penalty = self.consecutive_errors as u64 * 100;
        latency_penalty + error_penalty
    }

    /// Checks if this nameserver is considered healthy.
    fn is_healthy(&self) -> bool {
        // Consider unhealthy if >3 consecutive errors
        self.consecutive_errors < 3
    }
}

impl LatencyTracker {
    /// Creates a new latency tracker.
    pub fn new() -> Self {
        Self {
            metrics: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Records a successful request to a nameserver.
    ///
    /// # Arguments
    ///
    /// * `addr` - Nameserver address
    /// * `latency` - Request latency
    pub fn record_success(&self, addr: &CheetahString, latency: Duration) {
        let mut metrics = self.metrics.write();
        metrics
            .entry(addr.clone())
            .or_insert_with(|| LatencyMetrics::new(100))
            .record_success(latency);
    }

    /// Records a failed request to a nameserver.
    ///
    /// # Arguments
    ///
    /// * `addr` - Nameserver address
    pub fn record_error(&self, addr: &CheetahString) {
        let mut metrics = self.metrics.write();
        metrics
            .entry(addr.clone())
            .or_insert_with(|| LatencyMetrics::new(100))
            .record_error();
    }

    /// Selects a NameServer candidate, returning `None` for an empty slice.
    ///
    /// Among candidates with recorded metrics and fewer than three consecutive
    /// errors, chooses the lowest score. The score is P99 latency in whole
    /// milliseconds plus 100 per consecutive error. Ties keep input order.
    ///
    /// If no tracked candidate is healthy, chooses the first address without
    /// metrics. If all candidates are unhealthy, returns the first candidate
    /// so the caller can still attempt recovery.
    pub fn select_best<'a>(&self, candidates: &'a [CheetahString]) -> Option<&'a CheetahString> {
        if candidates.is_empty() {
            return None;
        }

        let metrics = self.metrics.read();

        // Prefer healthy measured endpoints, then cold endpoints, and retain one unhealthy endpoint
        // only as a last resort so an isolated endpoint can eventually reach circuit-breaker recovery.
        let mut best: Option<(&CheetahString, u64)> = None;
        let mut first_cold = None;
        let mut first_unhealthy = None;

        for addr in candidates {
            if let Some(m) = metrics.get(addr) {
                if !m.is_healthy() {
                    if first_unhealthy.is_none() {
                        first_unhealthy = Some(addr);
                    }
                    continue;
                }

                let score = m.score();
                match best {
                    None => best = Some((addr, score)),
                    Some((_, best_score)) if score < best_score => {
                        best = Some((addr, score));
                    }
                    _ => {}
                }
            } else if first_cold.is_none() {
                first_cold = Some(addr);
            }
        }

        best.map(|(addr, _)| addr).or(first_cold).or(first_unhealthy)
    }

    /// Returns the stored P99 latency for this NameServer, or `None` if it has no metrics entry.
    ///
    /// An entry with only failed requests returns `Some(Duration::ZERO)` until the
    /// first successful sample. Later failures leave the stored percentile unchanged.
    pub fn get_p99(&self, addr: &CheetahString) -> Option<Duration> {
        let metrics = self.metrics.read();
        metrics.get(addr).map(|m| m.p99)
    }

    /// Gets consecutive error count for a nameserver.
    pub fn get_error_count(&self, addr: &CheetahString) -> u32 {
        let metrics = self.metrics.read();
        metrics.get(addr).map(|m| m.consecutive_errors).unwrap_or(0)
    }

    /// Checks if a nameserver is considered healthy.
    pub fn is_healthy(&self, addr: &CheetahString) -> bool {
        let metrics = self.metrics.read();
        metrics.get(addr).map(|m| m.is_healthy()).unwrap_or(true) // Unknown = healthy
    }

    /// Removes state for an endpoint after its retired session has drained.
    pub(crate) fn remove(&self, addr: &CheetahString) {
        self.metrics.write().remove(addr);
    }
}

impl Default for LatencyTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_latency_tracker_basic() {
        let tracker = LatencyTracker::new();
        let addr = CheetahString::from_static_str("127.0.0.1:9876");

        // Record some latencies
        tracker.record_success(&addr, Duration::from_millis(10));
        tracker.record_success(&addr, Duration::from_millis(15));
        tracker.record_success(&addr, Duration::from_millis(20));

        // Should have metrics now
        assert!(tracker.get_p99(&addr).is_some());
        assert!(tracker.is_healthy(&addr));
    }

    #[test]
    fn test_latency_tracker_error_handling() {
        let tracker = LatencyTracker::new();
        let addr = CheetahString::from_static_str("127.0.0.1:9876");

        // Record multiple errors
        tracker.record_error(&addr);
        tracker.record_error(&addr);
        assert!(tracker.is_healthy(&addr)); // Still healthy (<3 errors)

        tracker.record_error(&addr);
        assert!(!tracker.is_healthy(&addr)); // Now unhealthy (>=3 errors)

        // Success resets error counter
        tracker.record_success(&addr, Duration::from_millis(10));
        assert!(tracker.is_healthy(&addr));
    }

    #[test]
    fn test_nameserver_selection() {
        let tracker = LatencyTracker::new();

        let addr1 = CheetahString::from_static_str("127.0.0.1:9876");
        let addr2 = CheetahString::from_static_str("127.0.0.1:9877");
        let addr3 = CheetahString::from_static_str("127.0.0.1:9878");

        // addr1: Low latency, healthy
        tracker.record_success(&addr1, Duration::from_millis(5));
        tracker.record_success(&addr1, Duration::from_millis(6));

        // addr2: High latency, healthy
        tracker.record_success(&addr2, Duration::from_millis(50));
        tracker.record_success(&addr2, Duration::from_millis(60));

        // addr3: Low latency, but has errors
        tracker.record_success(&addr3, Duration::from_millis(10));
        tracker.record_error(&addr3);
        tracker.record_error(&addr3);
        tracker.record_error(&addr3); // Now unhealthy

        let candidates = vec![addr1.clone(), addr2.clone(), addr3.clone()];
        let best = tracker.select_best(&candidates);

        // Should select addr1 (lowest latency + healthy)
        assert_eq!(best, Some(&addr1));
    }

    #[test]
    fn unhealthy_first_candidate_does_not_hide_cold_backup() {
        let tracker = LatencyTracker::new();
        let unhealthy = CheetahString::from_static_str("127.0.0.1:9876");
        let cold = CheetahString::from_static_str("127.0.0.1:9877");
        tracker.record_error(&unhealthy);
        tracker.record_error(&unhealthy);
        tracker.record_error(&unhealthy);

        let candidates = vec![unhealthy, cold.clone()];

        assert_eq!(tracker.select_best(&candidates), Some(&cold));
    }

    #[test]
    fn isolated_unhealthy_candidate_remains_available_for_recovery_probe() {
        let tracker = LatencyTracker::new();
        let unhealthy = CheetahString::from_static_str("127.0.0.1:9876");
        tracker.record_error(&unhealthy);
        tracker.record_error(&unhealthy);
        tracker.record_error(&unhealthy);

        assert_eq!(tracker.select_best(std::slice::from_ref(&unhealthy)), Some(&unhealthy));
    }
}
