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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::time::Duration;

use cheetah_string::CheetahString;
use parking_lot::Mutex;
use rocketmq_runtime::common::time_utils::current_millis;
use tokio::sync::Notify;

/// One consumer queue of a group that consumes in order.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct OrderQueue {
    pub(crate) topic: CheetahString,
    pub(crate) group: CheetahString,
    pub(crate) queue_id: i32,
}

/// Tells when to look at an ordered queue again, for POPs that wait until its messages are visible.
///
/// It keeps one time in milliseconds for each queue, so its size does not depend on the message rate.
#[derive(Default)]
pub(crate) struct OrderLockTimer {
    plan: Mutex<Plan>,
    earlier: Notify,
}

#[derive(Default)]
struct Plan {
    by_queue: HashMap<OrderQueue, u64>,
    by_time: BTreeSet<(u64, OrderQueue)>,
    /// When [`OrderLockTimer::due`] looks at the plan again without a notification.
    sleeps_until: u64,
}

impl Plan {
    fn remove(&mut self, queue: &OrderQueue) {
        if let Some((queue, at)) = self.by_queue.remove_entry(queue) {
            self.by_time.remove(&(at, queue));
        }
    }
}

impl OrderLockTimer {
    /// Replaces the planned time of the queue. `None` leaves the queue without one.
    pub(crate) fn set(&self, queue: OrderQueue, at: Option<u64>) {
        let mut plan = self.plan.lock();
        plan.remove(&queue);
        let Some(at) = at else {
            return;
        };
        plan.by_queue.insert(queue.clone(), at);
        plan.by_time.insert((at, queue));
        if at < plan.sleeps_until {
            // Once is enough until the timer sleeps again.
            plan.sleeps_until = 0;
            drop(plan);
            self.earlier.notify_one();
        }
    }

    /// Plans to look at the queue at this time, unless it is planned earlier.
    pub(crate) fn set_at_latest(&self, queue: OrderQueue, at: u64) {
        let planned = self.plan.lock().by_queue.get(&queue).copied();
        if planned.is_none_or(|planned| planned > at) {
            self.set(queue, Some(at));
        }
    }

    /// Waits for the next queue whose time has come and removes it from the plan.
    pub(crate) async fn due(&self) -> OrderQueue {
        loop {
            let wait = {
                let mut plan = self.plan.lock();
                let next = plan.by_time.first().map(|(at, _)| *at);
                let now = current_millis();
                if next.is_some_and(|at| at <= now) {
                    if let Some((_, queue)) = plan.by_time.pop_first() {
                        plan.by_queue.remove(&queue);
                        return queue;
                    }
                }
                plan.sleeps_until = next.unwrap_or(u64::MAX);
                next.map(|at| Duration::from_millis(at.saturating_sub(now)))
            };
            tokio::select! {
                _ = self.earlier.notified() => {}
                _ = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn planned(&self, queue: &OrderQueue) -> Option<u64> {
        self.plan.lock().by_queue.get(queue).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(queue_id: i32) -> OrderQueue {
        OrderQueue {
            topic: "topic".into(),
            group: "group".into(),
            queue_id,
        }
    }

    #[tokio::test]
    async fn queues_come_up_in_the_order_of_their_last_planned_time() {
        let timer = OrderLockTimer::default();
        let now = current_millis();
        timer.set(queue(0), Some(now + 60_000));
        let mut due = Box::pin(timer.due());
        assert!(futures::poll!(&mut due).is_pending());

        // The timer sleeps for a minute, an earlier time has to end that.
        timer.set(queue(1), Some(now + 40));
        timer.set(queue(2), Some(now + 20));
        timer.set(queue(3), Some(now + 10));
        timer.set(queue(3), None);
        timer.set_at_latest(queue(1), now + 50);
        timer.set_at_latest(queue(0), now + 30);
        assert_eq!(timer.planned(&queue(3)), None);
        let mut order = vec![due.await.queue_id];
        for _ in 0..2 {
            order.push(timer.due().await.queue_id);
        }
        assert_eq!(order, [2, 0, 1]);
        assert!(current_millis() >= now + 40);
        let plan = timer.plan.lock();
        assert!(plan.by_queue.is_empty() && plan.by_time.is_empty());
    }
}
