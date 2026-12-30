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

//! Independent byte-bounded LRU caches with cancellable, shared misses.
//! Entries cover immutable half-open ranges. In-flight work runs in the
//! caller's future so that dropping the last waiter cancels provider I/O.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use tokio::sync::OnceCell;

use super::{bounded, Digest, ReadError, RequestContext};

type Key = (Digest, u64);

struct Entry<T> {
    end: u64,
    weight: usize,
    tick: u64,
    value: Arc<T>,
}

type Flight<T> = OnceCell<Arc<T>>;

struct State<T> {
    cached: BTreeMap<Key, Entry<T>>,
    oldest: BTreeMap<u64, Key>,
    flights: HashMap<(Key, u64), Weak<Flight<T>>>,
    tick: u64,
    used: usize,
    limit: usize,
}

impl<T> State<T> {
    fn hit(&mut self, key: Key, end: u64) -> Option<Arc<T>> {
        let (&found, entry) = self.cached.range_mut(..=key).next_back()?;
        if found.0 != key.0 || entry.end < end {
            return None;
        }
        self.oldest.remove(&entry.tick);
        self.tick = self.tick.wrapping_add(1);
        entry.tick = self.tick;
        self.oldest.insert(self.tick, found);
        Some(entry.value.clone())
    }

    fn insert(&mut self, key: Key, end: u64, weight: usize, value: Arc<T>) {
        if weight == 0 || weight > self.limit {
            return;
        }
        if let Some(old) = self.cached.remove(&key) {
            self.oldest.remove(&old.tick);
            self.used -= old.weight;
        }
        while self.used > self.limit - weight {
            let Some((_, oldest)) = self.oldest.pop_first() else {
                return;
            };
            if let Some(old) = self.cached.remove(&oldest) {
                self.used -= old.weight;
            }
        }
        self.used += weight;
        self.tick = self.tick.wrapping_add(1);
        self.oldest.insert(self.tick, key);
        self.cached.insert(
            key,
            Entry {
                end,
                weight,
                tick: self.tick,
                value,
            },
        );
    }
}

pub(super) struct Cache<T>(Mutex<State<T>>);

impl<T> Cache<T> {
    pub(super) fn new(limit: usize) -> Self {
        Self(Mutex::new(State {
            cached: BTreeMap::new(),
            oldest: BTreeMap::new(),
            flights: HashMap::new(),
            tick: 0,
            used: 0,
            limit,
        }))
    }

    pub(super) async fn get(
        &self,
        ctx: &RequestContext,
        digest: Digest,
        wanted: Range<u64>,
        load: impl Future<Output = Result<(Range<u64>, usize, T), ReadError>>,
    ) -> Result<Arc<T>, ReadError> {
        let key = (digest, wanted.start);
        let cell = {
            let mut state = self.0.lock();
            if let Some(hit) = state.hit(key, wanted.end) {
                return Ok(hit);
            }
            // Weak references never keep a failed or cancelled operation alive.
            state.flights.retain(|_, flight| flight.strong_count() > 0);
            let flight = state.flights.entry((key, wanted.end)).or_default();
            flight.upgrade().unwrap_or_else(|| {
                let cell = Arc::new(OnceCell::new());
                *flight = Arc::downgrade(&cell);
                cell
            })
        };
        bounded(ctx, async {
            cell.get_or_try_init(|| async {
                let (covered, weight, value) = load.await?;
                if covered.start > wanted.start || covered.end < wanted.end {
                    return Err(ReadError::Corrupt);
                }
                let value = Arc::new(value);
                self.0
                    .lock()
                    .insert((digest, covered.start), covered.end, weight, value.clone());
                Ok(value)
            })
            .await
            .cloned()
        })
        .await
    }
}
