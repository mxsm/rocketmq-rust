/*
 * Copyright 2023 The RocketMQ Rust Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::alloc::System;
use std::cell::Cell;
use std::hint::black_box;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;

use bytes::Bytes;
use cheetah_string::CheetahText;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::message::{HostAddr, Message, Properties, StoreMeta, StoredMessage};

struct CountingAllocator;

thread_local! {
    // The test harness can allocate concurrently on other threads.
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: The allocator delegates all memory operations to the standard
// allocator and only updates a non-allocating thread-local counter.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|allocations| allocations.set(allocations.get().saturating_add(1)));
        // SAFETY: The call is delegated unchanged to the standard allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: The pointer and layout were provided by the global allocation API.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

fn allocations_for<R>(operation: impl FnOnce() -> R) -> usize {
    ALLOCATIONS.with(|allocations| allocations.set(0));
    let result = operation();
    black_box(&result);
    ALLOCATIONS.with(Cell::get)
}

#[test]
fn allocation_measurements_ignore_other_threads() {
    let start = AtomicBool::new(false);
    let finished = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            while !start.load(Ordering::Acquire) {
                thread::yield_now();
            }
            drop(black_box(Box::new(7_u8)));
            finished.store(true, Ordering::Release);
        });

        let allocations = allocations_for(|| {
            start.store(true, Ordering::Release);
            while !finished.load(Ordering::Acquire) {
                thread::yield_now();
            }
        });
        assert_eq!(
            allocations, 0,
            "allocations on another thread must not affect the measurement"
        );
    });

    assert_eq!(
        allocations_for(|| Box::new(black_box(7_u8))),
        1,
        "allocations on the measured thread must still be counted"
    );
}

#[test]
fn borrowed_message_lookups_and_ids_do_not_allocate() {
    let mut stored = StoredMessage {
        meta: StoreMeta {
            store_host: HostAddr::V4([127, 0, 0, 1], 10911),
            commit_log_offset: 123,
            ..Default::default()
        },
        ..Default::default()
    };
    stored.properties.set("KEYS", "order-1001").unwrap();
    stored.properties.set("TAGS", "paid").unwrap();
    assert_eq!(
        allocations_for(|| {
            assert_eq!(stored.offset_msg_id().as_str(), "7F00000100002A9F000000000000007B");
            assert_eq!(stored.client_msg_id().as_str(), stored.offset_msg_id().as_str());
        }),
        0
    );

    let existing_key_allocations = allocations_for(|| stored.property(black_box("KEYS")));
    let missing_key_allocations = allocations_for(|| stored.property(black_box("NOT_EXISTS")));

    assert_eq!(
        existing_key_allocations, 0,
        "existing key lookup allocated {existing_key_allocations} times"
    );
    assert_eq!(
        missing_key_allocations, 0,
        "missing key lookup allocated {missing_key_allocations} times"
    );

    let bytes = Bytes::from_static(b"TAGS\x01paid\x02KEYS\x01order-1001\x02");
    let mut single = Message::default();
    *single.properties_mut() = Properties::from_frame(CheetahText::try_from_bytes(bytes).unwrap()).unwrap();
    assert_eq!(
        allocations_for(|| {
            assert_eq!(single.tags(), Some("paid"));
            assert_eq!(single.property("KEYS"), Some("order-1001"));
            assert_eq!(single.properties().iter().count(), 2);
            assert!(single.properties().get("missing").is_none());
        }),
        0
    );

    let id = "0123456789abcdef0123456789abcdef0123456789abcdef01234567";
    single.put_property("UNIQ_KEY", id).unwrap();
    single.put_property("DELAY", id).unwrap();
    assert_eq!(
        allocations_for(|| {
            MessageClientIDSetter::set_uniq_id(&mut single).unwrap();
            single.ensure_client_id().unwrap();
            assert_eq!(single.delay_time_level(), 0);
        }),
        0,
        "checking an existing ID and parsing a typed field should only borrow their values"
    );
}
