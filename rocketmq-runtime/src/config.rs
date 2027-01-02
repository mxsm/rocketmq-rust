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

use std::time::Duration;

use crate::blocking::BlockingLanePolicies;
use crate::error::RuntimeContractViolation;
use crate::RuntimeContractPolicy;

/// Minimum shared blocking capacity reserving one slot per managed lane (storage I/O, metadata I/O, and CPU crypto).
pub const MIN_ENTRYPOINT_BLOCKING_THREADS: usize = 3;
/// Maximum supported shared blocking capacity for the managed lanes.
pub const MAX_ENTRYPOINT_BLOCKING_THREADS: usize = 512;
/// Shutdown budget used when no lifecycle deadline applies.
///
/// A process that runs a [`ServiceLifecycle`](crate::ServiceLifecycle) takes
/// its shutdown deadline from the lifecycle configuration instead.
pub(crate) const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Thread, driver, scheduler and shutdown policy for one owned Tokio runtime.
///
/// [`Default`] uses the available CPU parallelism, falling back to four
/// workers. [`Self::for_parallelism`] derives a saturating, capped blocking
/// limit and aligns the managed lane concurrency with it. The three managed
/// lanes (storage I/O, metadata I/O, and CPU crypto) share `max_blocking_threads`,
/// while the consume listener lane uses its own separate capacity inside
/// [`Self::tokio_blocking_threads`].
///
/// Validation performs no I/O or thread creation. Disabling a driver is a
/// caller capability choice: networking needs I/O, while timers, scheduling
/// and deadline-based waits need the time driver.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// Number of asynchronous worker threads; must be positive.
    pub worker_threads: usize,
    /// Shared blocking limit for storage I/O, metadata I/O, and CPU crypto.
    ///
    /// [`RuntimeConfig::tokio_blocking_threads`] adds the consume listener's
    /// separate capacity and the blocking thread headroom to this limit.
    pub max_blocking_threads: usize,
    /// Nonblank prefix used for runtime worker threads.
    pub thread_name: String,
    /// Optional stack size in bytes; `None` retains Tokio's default.
    pub thread_stack_size: Option<usize>,
    /// Idle blocking-thread lifetime.
    pub thread_keep_alive: Duration,
    /// Fallback budget for owner shutdown entrypoints called without a deadline.
    ///
    /// A process that runs a `ServiceLifecycle` passes the lifecycle's
    /// deadline instead, so this budget applies only to owners shut down
    /// without one. Calls that accept an explicit absolute deadline use that
    /// deadline.
    /// This is not a per-task execution timeout and cannot stop a blocking
    /// closure already running on an operating-system thread.
    pub shutdown_timeout: Duration,
    /// Per-lane admission, queueing and deadline policies.
    pub blocking_lane_policies: BlockingLanePolicies,
    /// Enables Tokio's I/O driver; enabled in the default profile.
    pub enable_io: bool,
    /// Enables Tokio's timer driver; enabled in the default profile.
    pub enable_time: bool,
    /// Number of scheduler ticks between a worker's checks for I/O and timer
    /// events; `None` retains Tokio's default of 61.
    ///
    /// A worker counts one tick per task it polls. A larger value checks less
    /// often, which saves the driver's system calls when many short tasks are
    /// ready, while new events may wait behind more tasks. A configured value
    /// must be positive.
    pub event_interval: Option<u32>,
}

impl RuntimeConfig {
    /// Derives a runtime profile from the effective CPU quota.
    /// Call [`Self::validate`] to check the result, including the thread name.
    ///
    /// `available_parallelism` should be the cgroup-aware value reported by
    /// [`std::thread::available_parallelism`]. Keeping it explicit makes the
    /// derivation deterministic in bootstrap tests and container profiles.
    ///
    /// # Examples
    ///
    ///     use rocketmq_runtime::RuntimeConfig;
    ///
    ///     let config = RuntimeConfig::for_parallelism("  ", 0);
    ///     assert_eq!(config.worker_threads, 1);
    ///     assert!(config.validate().is_err());
    pub fn for_parallelism(thread_name: impl Into<String>, available_parallelism: usize) -> Self {
        let parallelism = available_parallelism.max(1);
        let max_blocking_threads = parallelism
            .saturating_mul(4)
            .clamp(MIN_ENTRYPOINT_BLOCKING_THREADS, MAX_ENTRYPOINT_BLOCKING_THREADS);
        let mut blocking_lane_policies = BlockingLanePolicies::for_parallelism(parallelism);
        blocking_lane_policies.cap_concurrency(max_blocking_threads);
        Self {
            worker_threads: parallelism,
            max_blocking_threads,
            thread_name: thread_name.into(),
            thread_stack_size: None,
            thread_keep_alive: Duration::from_secs(30),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            blocking_lane_policies,
            enable_io: true,
            enable_time: true,
            event_interval: None,
        }
    }

    /// Applies an explicit shared blocking limit and caps the managed lane ceilings.
    ///
    /// Leaves the consume listener lane's separate capacity untouched.
    ///
    /// # Errors
    ///
    /// Returns a contract violation when `limit` is outside
    /// [`MIN_ENTRYPOINT_BLOCKING_THREADS`]..=[`MAX_ENTRYPOINT_BLOCKING_THREADS`]
    /// or when the resulting configuration fails validation.
    pub fn with_max_blocking_threads(mut self, limit: usize) -> Result<Self, RuntimeContractViolation> {
        if !(MIN_ENTRYPOINT_BLOCKING_THREADS..=MAX_ENTRYPOINT_BLOCKING_THREADS).contains(&limit) {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::MaxBlockingThreadsWithinSupportedRange,
            });
        }
        self.max_blocking_threads = limit;
        self.blocking_lane_policies.cap_concurrency(limit);
        self.validate()?;
        Ok(self)
    }

    /// Tokio blocking threads beyond the managed capacity: one eighth of it,
    /// and at least two.
    ///
    /// Direct `spawn_blocking` calls, DNS resolution and `tokio::fs` share the
    /// Tokio pool with admitted lane work. Without headroom they could take the
    /// threads that admitted work is counting on, and that work would queue
    /// inside Tokio where admission cannot see it.
    pub fn blocking_thread_headroom(&self) -> usize {
        (self.max_blocking_threads / 8).max(2)
    }

    /// Size of the Tokio blocking pool: the managed capacity and
    /// [`Self::blocking_thread_headroom`].
    ///
    /// The consume listener lane runs on its own resident threads, which, like
    /// Tokio's blocking threads, start on demand and retire after
    /// [`Self::thread_keep_alive`] without work.
    pub fn tokio_blocking_threads(&self) -> usize {
        self.max_blocking_threads
            .saturating_add(self.blocking_thread_headroom())
    }

    /// Creates the server default value.
    pub fn server_default(thread_name: impl Into<String>) -> Self {
        Self {
            thread_name: thread_name.into(),
            ..Self::default()
        }
    }

    /// Creates the broker default value.
    pub fn broker_default() -> Self {
        Self::server_default("rocketmq-broker")
    }

    /// Creates the namesrv default value.
    pub fn namesrv_default() -> Self {
        Self::server_default("rocketmq-namesrv")
    }

    /// Creates the proxy default value.
    pub fn proxy_default() -> Self {
        Self::server_default("rocketmq-proxy")
    }

    /// Creates the controller default value.
    pub fn controller_default() -> Self {
        Self::server_default("rocketmq-controller")
    }

    /// Validates this value.
    ///
    /// # Errors
    ///
    /// Returns a deterministic contract violation when a runtime setting is
    /// structurally invalid. It performs no I/O and never creates a runtime.
    pub fn validate(&self) -> Result<(), RuntimeContractViolation> {
        if self.worker_threads == 0 {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::WorkerThreadsPositive,
            });
        }
        if self.max_blocking_threads == 0 {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::MaxBlockingThreadsPositive,
            });
        }
        if self.max_blocking_threads > MAX_ENTRYPOINT_BLOCKING_THREADS {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::MaxBlockingThreadsWithinSupportedRange,
            });
        }
        if self.thread_name.trim().is_empty() {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::ThreadNameNotBlank,
            });
        }
        if matches!(self.thread_stack_size, Some(0)) {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::ThreadStackSizePositive,
            });
        }
        if matches!(self.event_interval, Some(0)) {
            return Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::EventIntervalPositive,
            });
        }
        self.blocking_lane_policies
            .validate_for_global_capacity(self.max_blocking_threads)?;
        Ok(())
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let parallelism = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
        Self::for_parallelism("rocketmq-runtime", parallelism)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entrypoint_profiles_derive_bounded_cpu_and_lane_budgets() {
        for (parallelism, expected_workers, expected_blocking) in [(0, 1, 4), (1, 1, 4), (2, 2, 8), (32, 32, 128)] {
            let config = RuntimeConfig::for_parallelism("profile-test", parallelism);
            assert_eq!(config.worker_threads, expected_workers);
            assert_eq!(config.max_blocking_threads, expected_blocking);
            assert!(config.blocking_lane_policies.storage_io.max_concurrency <= expected_blocking);
            assert!(config.blocking_lane_policies.metadata_io.max_concurrency <= expected_blocking);
            assert!(config.blocking_lane_policies.cpu_crypto.max_concurrency <= expected_blocking);
            config.validate().expect("derived entrypoint profile is valid");
        }

        let capped = RuntimeConfig::for_parallelism("large-profile-test", usize::MAX);
        assert_eq!(capped.max_blocking_threads, MAX_ENTRYPOINT_BLOCKING_THREADS);
        assert_eq!(
            RuntimeConfig::for_parallelism("headroom-test", 32).tokio_blocking_threads(),
            128 + 16
        );
        let single_cpu = RuntimeConfig::for_parallelism("single-cpu-test", 1);
        assert_eq!(single_cpu.blocking_lane_policies.consume_listener.max_concurrency, 64);
        assert_eq!(single_cpu.tokio_blocking_threads(), 4 + 2);
    }

    #[test]
    fn explicit_blocking_limit_has_safe_bounds_and_caps_lanes() {
        let config = RuntimeConfig::for_parallelism("override-test", 16)
            .with_max_blocking_threads(6)
            .expect("explicit safe limit");
        assert_eq!(config.max_blocking_threads, 6);
        assert_eq!(config.tokio_blocking_threads(), 6 + 2);
        assert_eq!(
            config.blocking_lane_policies.consume_listener.max_concurrency, 64,
            "an explicit managed limit leaves the listener lane's own capacity alone"
        );
        assert_eq!(config.blocking_lane_policies.storage_io.max_concurrency, 6);
        assert_eq!(config.blocking_lane_policies.metadata_io.max_concurrency, 6);
        assert!(config.blocking_lane_policies.cpu_crypto.max_concurrency <= 6);

        for invalid in [0, 1, 2, MAX_ENTRYPOINT_BLOCKING_THREADS + 1] {
            assert!(RuntimeConfig::for_parallelism("invalid-override", 4)
                .with_max_blocking_threads(invalid)
                .is_err());
        }
    }

    #[test]
    fn server_profiles_keep_tokio_default_event_interval() {
        for config in [
            RuntimeConfig::default(),
            RuntimeConfig::broker_default(),
            RuntimeConfig::namesrv_default(),
            RuntimeConfig::proxy_default(),
            RuntimeConfig::controller_default(),
        ] {
            assert_eq!(config.event_interval, None, "{} profile", config.thread_name);
        }
    }

    #[test]
    fn event_interval_must_be_positive_when_set() {
        let zero = RuntimeConfig {
            event_interval: Some(0),
            ..RuntimeConfig::broker_default()
        };
        assert!(matches!(
            zero.validate(),
            Err(RuntimeContractViolation::InvalidConfiguration {
                policy: RuntimeContractPolicy::EventIntervalPositive,
            })
        ));

        for valid in [1, 61, 127, 511, u32::MAX] {
            RuntimeConfig {
                event_interval: Some(valid),
                ..RuntimeConfig::broker_default()
            }
            .validate()
            .expect("a positive event interval is valid");
        }
    }
}
