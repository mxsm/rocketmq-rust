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

use super::*;
use crate::processor::processor_service::pop_buffer_merge_service::retirement_tests::Fixture;

#[tokio::test]
async fn orderly_change_waits_for_the_pop_queue_lock_and_always_releases_it() {
    let mut fixture = Fixture::new().await;
    let state = fixture.broker.runtime_state_mut();
    let offsets = state.consumer_offset_manager_handle();
    let queue_locks = fixture.processor.queue_lock_manager().clone();
    let processor = Arc::new(ChangeInvisibleTimeProcessor::new(
        ChangeInvisibleTimeProcessorContext::new(
            ChangeInvisibleTimePolicy::from_config(&state.broker_config(), state.store_host()),
            state.topic_config_manager_handle(),
            offsets.query_capability(),
            ChangeInvisibleTimeOrderCapability::new(&state.consumer_order_info_manager_handle()),
            ChangeInvisibleTimeLiteCapability { processor: Weak::new() },
            state.broker_stats_manager_handle(),
            ChangeInvisibleTimeStoreCapability::new(&state.escape_bridge()),
            ChangeInvisibleTimePopCapability::new(&fixture.merge),
            queue_locks.clone(),
        ),
    ));
    let topic = CheetahString::from_static_str("retirement-topic");
    let group = CheetahString::from_static_str("retirement-group");
    let header = ChangeInvisibleTimeRequestHeader {
        topic: topic.clone(),
        consumer_group: group.clone(),
        queue_id: 0,
        offset: 5,
        invisible_time: 90_000,
        extra_info: ExtraInfoUtil::build_extra_info_with_offset(
            5,
            current_millis() as i64,
            60_000,
            999,
            "retirement-topic",
            "retirement-broker",
            0,
            5,
        )
        .into(),
        ..Default::default()
    };

    assert!(queue_locks.try_lock(&topic, &group, 0).await);
    let change = tokio::spawn({
        let processor = Arc::clone(&processor);
        async move {
            let extra_info = ExtraInfoUtil::split(header.extra_info.as_str());
            processor
                .process_change_invisible_time_for_order(&header, &extra_info)
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let waited = !change.is_finished();
    // The group moves past the message while the change waits, so the change has nothing to do.
    offsets.commit_offset("test".into(), &group, &topic, 0, 6);
    queue_locks.unlock(&topic, &group, 0).await;
    let response = tokio::time::timeout(std::time::Duration::from_secs(5), change).await;
    let released = queue_locks.try_lock(&topic, &group, 0).await;
    drop(processor);
    fixture.close().await;

    assert!(waited, "a change must not run while POP holds the queue");
    let mut response = response.unwrap().unwrap().unwrap().unwrap();
    assert_eq!(ResponseCode::from(response.code()), ResponseCode::Success);
    response.make_custom_header_to_net();
    let header = response
        .decode_command_custom_header::<ChangeInvisibleTimeResponseHeader>()
        .unwrap();
    assert_eq!(header.invisible_time, 0);
    assert!(released, "a change with nothing to do must release the queue");
}
