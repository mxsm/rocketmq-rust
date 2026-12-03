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
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::message::broker_message::BrokerMessage;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_envelope::MessageEnvelope;
use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::common::message::message_single::Message;

struct CountingAllocator;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: The allocator delegates all memory operations to the standard
// allocator and only records allocation counts for this integration test crate.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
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
    ALLOCATIONS.store(0, Ordering::Relaxed);
    let result = operation();
    black_box(&result);
    ALLOCATIONS.load(Ordering::Relaxed)
}

fn broker_message_with_properties() -> BrokerMessage {
    let mut envelope = MessageEnvelope::default();
    envelope.message_mut().put_property(
        CheetahString::from_static_str("KEYS"),
        CheetahString::from_static_str("order-1001"),
    );
    envelope.message_mut().put_property(
        CheetahString::from_static_str("TAGS"),
        CheetahString::from_static_str("paid"),
    );

    BrokerMessage::from_envelope(envelope)
}

#[test]
fn broker_message_property_lookup_allocation_baseline_is_bounded() {
    let broker_message = broker_message_with_properties();

    let existing_key_allocations = allocations_for(|| broker_message.property(black_box("KEYS")));
    let missing_key_allocations = allocations_for(|| broker_message.property(black_box("NOT_EXISTS")));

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
    *single.properties_mut() = MessageProperties::from_frame_bytes(bytes);
    assert_eq!(
        allocations_for(|| {
            assert_eq!(single.tags(), Some("paid"));
            assert_eq!(single.property("KEYS"), Some("order-1001"));
            assert_eq!(single.properties().iter().count(), 2);
            assert!(!single.properties().contains_key("missing"));
        }),
        0
    );

    let id = "0123456789abcdef0123456789abcdef0123456789abcdef01234567";
    single.put_property("UNIQ_KEY".into(), id.into());
    single.put_property("DELAY".into(), id.into());
    assert_eq!(
        allocations_for(|| {
            MessageClientIDSetter::set_uniq_id(&mut single);
            single.ensure_client_id().unwrap();
            assert_eq!(single.delay_time_level(), 0);
        }),
        0,
        "checking an existing ID and parsing a typed field should only borrow their values"
    );
}
