// Copyright 2026 The RocketMQ Rust Authors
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

//! Only the owner can authorize publication. The executor can stop waiting
//! before its worker stops running, so the worker never writes a report.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::FutureExt;
use futures::future::Shared;
use rocketmq_runtime::{BlockingExecutor, RuntimeErrorKind, ShutdownDeadline};
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::Pending;
use crate::commands::diagnose::{Stop, output_closed};
use crate::commands::task::{Data, Report, Status};

pub(in crate::commands) enum Failure {
    Stopped(Stop),
    Io,
}

impl Pending {
    pub(in crate::commands) async fn publish(
        self,
        report: &mut Report,
        io: &BlockingExecutor,
        stop: Shared<impl Future<Output = Stop> + Send + 'static>,
        deadline: Instant,
    ) {
        let result = guarded_save(io, stop, deadline, move |stopped| {
            let Self { dest, window } = self;
            let mut bytes = serde_json::to_vec(&window).ok()?;
            bytes.push(b'\n');
            // Enforce the same semantic constraints on both sides of a handoff.
            let id = window.restore()?.id;
            dest.save(&bytes, stopped).ok()?;
            Some(id)
        })
        .await;
        match result {
            Ok(id) => {
                if let Data::Lag(data) = &mut report.data {
                    data.saved_window_id = Some(id);
                }
            }
            Err(Failure::Stopped(reason)) => {
                report.status = reason.status();
                report.output_closed = matches!(reason, Stop::Closed);
            }
            Err(Failure::Io) => {
                report.status = Status::Failed;
                report.record_lag_error("task", "snapshot_save");
            }
        }
    }
}

// Revocation and the worker's final link admission compete for one permit.
// A dropped embedded call revokes it even if storage I/O cannot be aborted.
struct RevokeOnDrop(Arc<AtomicBool>);

impl Drop for RevokeOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(in crate::commands) async fn guarded_save(
    io: &BlockingExecutor,
    stop: Shared<impl Future<Output = Stop> + Send + 'static>,
    deadline: Instant,
    save: impl FnOnce(&mut dyn FnMut() -> bool) -> Option<String> + Send + 'static,
) -> Result<String, Failure> {
    let limit = ShutdownDeadline::at(
        deadline
            .into_std()
            .min(ShutdownDeadline::after(io.policy().task_timeout).instant()),
    );
    let owner = RevokeOnDrop(Arc::new(AtomicBool::new(false)));
    let claimed = owner.0.clone();
    let signal = stop.clone();
    let (sender, receipt) = oneshot::channel();
    let work = io.spawn_io_until("admin-private-document", limit, move || {
        if claimed.load(Ordering::Acquire) {
            return;
        }
        let mut reason = None;
        // Poll the original signal at the commit point as well. A worker
        // can finish syncing before the async owner is scheduled again.
        let saved = save(&mut || {
            if claimed.load(Ordering::Acquire) {
                return true;
            }
            reason = signal
                .clone()
                .now_or_never()
                .or_else(|| limit.is_expired().then_some(Stop::Deadline))
                .or_else(|| output_closed().then_some(Stop::Closed));
            reason.is_some() || claimed.swap(true, Ordering::AcqRel)
        });
        let _ = sender.send(saved.ok_or_else(|| reason.map_or(Failure::Io, Failure::Stopped)));
    });

    let failure = tokio::select! {
        biased;
        reason = stop => Failure::Stopped(reason),
        result = work => match result {
            Ok(()) => return receipt.await.unwrap_or(Err(Failure::Io)),
            Err(e) if e.kind() == RuntimeErrorKind::TimedOut => Failure::Stopped(Stop::Deadline),
            Err(_) => Failure::Io,
        },
    };
    if owner.0.swap(true, Ordering::AcqRel) {
        // The link already won admission. Only its real result can tell
        // the caller whether the handoff was published.
        receipt.await.unwrap_or(Err(Failure::Io))
    } else {
        Err(failure)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::diagnose::wait_for_stop;
    use crate::commands::snapshot::file::Destination;
    use rocketmq_runtime::BlockingPoolPolicy;
    use std::fs;
    use std::time::Duration;

    #[derive(Clone, Copy)]
    enum Race {
        Interrupt,
        WorkerFirst,
        OwnerCancelled,
        CallerDropped,
        LaneTimeout,
        CommandDeadline,
        Published,
    }

    async fn race(case: Race) {
        let runtime = crate::commands::test_client_runtime();
        let group = runtime.service_context().task_group();
        let io = BlockingExecutor::new_isolated(
            BlockingPoolPolicy {
                task_timeout: Duration::from_secs(if matches!(case, Race::LaneTimeout) { 1 } else { 10 }),
                ..Default::default()
            },
            group.clone(),
        )
        .unwrap();
        let dir = std::env::temp_dir().join(format!("snapshot-race-{}", uuid::Uuid::new_v4().simple()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("window.json");
        let dest = Destination::prepare(&path).unwrap();

        let child = group.cancellation_token().child_token();
        let cancellation = child.clone();
        let (interrupt, signal) = oneshot::channel::<()>();
        let deadline = Instant::now() + Duration::from_secs(if matches!(case, Race::CommandDeadline) { 1 } else { 20 });
        let stop = wait_for_stop(
            async move {
                tokio::select! {
                    _ = signal => (),
                    _ = cancellation.cancelled() => (),
                }
            },
            deadline,
        )
        .shared();
        let (ready, entered) = oneshot::channel();
        let (resume, release) = std::sync::mpsc::channel();
        let (finished, done) = oneshot::channel();
        let mut operation = Box::pin(guarded_save(&io, stop, deadline, move |stopped| {
            let pause = || {
                ready.send(()).unwrap();
                release.recv_timeout(Duration::from_secs(10)).unwrap();
            };
            let saved = if matches!(case, Race::Published) {
                let result = dest.save(b"published", stopped);
                pause();
                result
            } else {
                dest.save(b"revoked", || {
                    pause();
                    stopped()
                })
            };
            drop(dest);
            let _ = finished.send(());
            saved.ok().map(|_| "window".into())
        }));
        tokio::select! {
            _ = &mut operation => panic!("worker never reached the link boundary"),
            result = entered => result.unwrap(),
        }
        if matches!(case, Race::WorkerFirst) {
            // Keep the owner's select unpolled until the worker finishes.
            // The last pre-link check itself must see the interrupt.
            interrupt.send(()).unwrap();
            resume.send(()).unwrap();
            done.await.unwrap();
            assert!(matches!(operation.await, Err(Failure::Stopped(Stop::Interrupt))));
        } else if matches!(case, Race::Published) {
            interrupt.send(()).unwrap();
            assert!(operation.as_mut().now_or_never().is_none());
            resume.send(()).unwrap();
            assert!(matches!(operation.await, Ok(id) if id == "window"));
            assert_eq!(fs::read(&path).unwrap(), b"published");
            fs::remove_file(&path).unwrap();
            done.await.unwrap();
        } else {
            match case {
                Race::CommandDeadline | Race::LaneTimeout => {
                    assert!(matches!(operation.await, Err(Failure::Stopped(Stop::Deadline))))
                }
                Race::CallerDropped => drop(operation),
                Race::Interrupt | Race::OwnerCancelled => {
                    if matches!(case, Race::Interrupt) {
                        interrupt.send(()).unwrap();
                    } else {
                        child.cancel();
                    }
                    assert!(matches!(operation.await, Err(Failure::Stopped(Stop::Interrupt))));
                }
                Race::Published | Race::WorkerFirst => unreachable!(),
            }
            resume.send(()).unwrap();
            done.await.unwrap();
        }
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
        fs::remove_dir(dir).unwrap();
    }

    #[tokio::test]
    async fn late_signal_host_cancellation_and_dropped_caller_revoke_the_link() {
        for case in [
            Race::Interrupt,
            Race::WorkerFirst,
            Race::OwnerCancelled,
            Race::CallerDropped,
        ] {
            race(case).await;
        }
    }

    #[tokio::test]
    async fn a_timed_out_worker_cannot_publish_when_released() {
        race(Race::LaneTimeout).await;
        race(Race::CommandDeadline).await;
    }

    #[tokio::test]
    async fn a_committed_link_keeps_its_receipt_on_late_interrupt() {
        race(Race::Published).await;
    }
}
