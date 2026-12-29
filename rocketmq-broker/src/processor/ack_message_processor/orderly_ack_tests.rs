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

use rocketmq_runtime::common::time_utils::current_millis;

use super::*;
use crate::processor::processor_service::pop_buffer_merge_service::retirement_tests::Fixture;

const TOPIC: &str = "retirement-topic";
const GROUP: &str = "retirement-group";

#[tokio::test]
async fn orderly_ack_uses_the_order_info_recorded_by_the_pop() {
    let mut fixture = Fixture::new().await;
    let state = fixture.broker.runtime_state_mut();
    let order_info = state.consumer_order_info_manager_handle();
    let offsets = state.consumer_offset_manager_handle();
    let processor = AckMessageProcessor::new(AckMessageProcessorContext::new(
        AckMessagePolicy::from_config(&state.broker_config(), state.store_host()),
        state.topic_config_manager_handle(),
        AckMessageOffsetCapability::new(&offsets),
        AckMessageOrderCapability::new(&order_info),
        state.broker_stats_manager_handle(),
        AckMessageStoreCapability::new(&state.escape_bridge()),
        state.pop_inflight_message_counter().clone(),
        AckMessagePopCapability::new(&fixture.processor),
        Vec::new(),
    ));
    let topic = CheetahString::from_static_str(TOPIC);
    let group = CheetahString::from_static_str(GROUP);
    let pop_time = current_millis();
    let invisible_time = 60_000;
    order_info.update(
        "attempt-1".into(),
        false,
        &topic,
        &group,
        0,
        pop_time,
        invisible_time,
        vec![10, 11, 12],
        &mut String::new(),
    );

    let pop_processor = Arc::clone(&fixture.processor);
    let arrivals = pop_processor.embedded_arrivals.get_or_init(Default::default);
    let listener = arrivals.listen(&topic, &group, 0, Vec::new());
    let mut waiting = Box::pin(listener.notified());
    assert!(futures::poll!(&mut waiting).is_pending());

    let mut progress = Vec::new();
    for ack_offset in [12, 10, 11] {
        let mut response = application_remoting_command_factory().create_success_response_command();
        processor
            .ack_orderly(
                topic.clone(),
                group.clone(),
                0,
                ack_offset,
                pop_time as i64,
                invisible_time as i64,
                &"test".into(),
                &mut response,
            )
            .await;
        progress.push((
            ack_offset,
            offsets.query_offset(&group, &topic, 0),
            order_info.check_block(&"attempt-2".into(), &topic, &group, 0, invisible_time),
            futures::poll!(&mut waiting).is_ready(),
        ));
    }
    drop(waiting);
    drop(listener);
    drop(pop_processor);
    drop(processor);
    fixture.close().await;

    // The offset stays at the first message without an ack. The last ack opens the queue and wakes the
    // POP that waits for it.
    assert_eq!(
        progress,
        vec![(12, 10, true, false), (10, 11, true, false), (11, 13, false, true)]
    );
}
