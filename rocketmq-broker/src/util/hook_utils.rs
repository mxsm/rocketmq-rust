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

use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::message::timer_request::normalize_timer_request_fields;
use rocketmq_model::common::message::timer_request::TimerPolicySnapshot;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all::DLQ_GROUP_TOPIC_PREFIX;
use rocketmq_model::common::mix_all::RETRY_GROUP_TOPIC_PREFIX;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::PropertyError;
use rocketmq_model::utils::queue_type_utils::QueueTypeUtils;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::MessageStoreConfig;
use rocketmq_store::PutMessagePreflight;
use rocketmq_store::PutMessageResult;
use rocketmq_store::PutMessageStatus;
use rocketmq_store::TimerMessageStore;
use rocketmq_store::TIMER_TOPIC;
use rocketmq_store_api::TimerStoreMode;
use tracing::error;
use tracing::warn;

use crate::schedule::schedule_message_service::delay_level_to_queue_id;

static PRINT_TIMES: AtomicI64 = AtomicI64::new(0);
const MAX_TOPIC_LENGTH: usize = 255;

pub struct HookUtils;

impl HookUtils {
    pub fn check_before_put_message(
        preflight: &PutMessagePreflight,
        message_store_config: &Arc<MessageStoreConfig>,
        msg: &AppendMessage,
    ) -> Option<PutMessageResult> {
        if preflight.is_shutdown() {
            warn!("message store has shutdown, so putMessage is forbidden");
            return Some(PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable));
        }

        if message_store_config.duplication_enable && matches!(message_store_config.broker_role, BrokerRole::Slave) {
            let value = PRINT_TIMES.fetch_add(1, Ordering::Relaxed);
            if (value % 50000) == 0 {
                warn!("message store is in slave mode, so putMessage is forbidden ");
            }

            return Some(PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable));
        }

        if !preflight.is_writeable() {
            let value = PRINT_TIMES.fetch_add(1, Ordering::SeqCst);
            if (value % 50000) == 0 {
                warn!(
                    "message store is not writeable, so putMessage is forbidden {}",
                    preflight.flag_bits()
                );
            }

            return Some(PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable));
        } else {
            PRINT_TIMES.store(0, Ordering::SeqCst);
        }

        let topic_data = msg.topic().as_bytes();
        if topic_data.len() > i8::MAX as usize
            && !msg.topic().starts_with(RETRY_GROUP_TOPIC_PREFIX)
            && !msg.topic().starts_with(DLQ_GROUP_TOPIC_PREFIX)
        {
            warn!(
                "putMessage message topic[{}] length too long {}, but it is not supported by broker",
                msg.topic(),
                topic_data.len()
            );
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        }
        if topic_data.len() > MAX_TOPIC_LENGTH {
            warn!(
                "putMessage message topic[{}] length too long {}, but it is not supported by broker",
                msg.topic(),
                topic_data.len()
            );
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        }

        if msg.message().get_body().is_none() {
            warn!("putMessage message topic[{}], but message body is null", msg.topic());
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        }
        if preflight.is_os_page_cache_busy(message_store_config.os_page_cache_busy_timeout_mills) {
            return Some(PutMessageResult::new_default(PutMessageStatus::OsPageCacheBusy));
        }

        None
    }

    pub fn check_inner_batch(
        topic_config_table: &Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        msg: &AppendMessage,
    ) -> Option<PutMessageResult> {
        if msg
            .message()
            .properties()
            .get(MessageConst::PROPERTY_INNER_NUM)
            .is_some()
            && !MessageSysFlag::check(msg.sys_flag().bits(), MessageSysFlag::INNER_BATCH_FLAG)
        {
            warn!(
                "[BUG]The message had property {} but is not an inner batch",
                MessageConst::PROPERTY_INNER_NUM
            );
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        }

        if MessageSysFlag::check(msg.sys_flag().bits(), MessageSysFlag::INNER_BATCH_FLAG) {
            let topic_config_ref = topic_config_table.get(msg.topic());
            let topic_config = topic_config_ref.as_deref().map(Arc::as_ref);
            if !QueueTypeUtils::is_batch_cq(topic_config) {
                error!("[BUG]The message is an inner batch but cq type is not batch cq");
                return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
            }
        }

        None
    }

    pub fn handle_schedule_message(
        message_store_config: &MessageStoreConfig,
        timer_message_store: Option<&TimerMessageStore>,
        max_delay_level: i32,
        msg: &mut AppendMessage,
    ) -> Option<PutMessageResult> {
        let tran_type = MessageSysFlag::get_transaction_value(msg.sys_flag().bits());
        if tran_type == MessageSysFlag::TRANSACTION_NOT_TYPE || tran_type == MessageSysFlag::TRANSACTION_COMMIT_TYPE {
            if !Self::is_rolled_timer_message(msg) && Self::check_if_timer_message(msg) {
                // The Extended Timeline admits timers without the file timer wheel, which does not
                // load beside it.
                if message_store_config.timer_store_mode != TimerStoreMode::ExtendedTimeline {
                    if !message_store_config.timer_wheel_enable {
                        // wheel timer is not enabled, reject the message
                        return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerNotEnable));
                    }
                    if timer_message_store.is_none() {
                        warn!("timer message store is unavailable while timer wheel is enabled");
                        return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerNotEnable));
                    }
                }
                if let Some(transform_res) =
                    Self::transform_timer_message(timer_message_store, message_store_config, msg)
                {
                    return Some(transform_res);
                }
            }
            // Delay Delivery
            if msg.message().delay_time_level() > 0 {
                if let Err(error) = Self::transform_delay_level_message(max_delay_level, msg) {
                    return Some(PutMessageResult::new_default(PutMessageStatus::from_property_error(
                        error,
                    )));
                }
            }
        }
        None
    }

    fn is_rolled_timer_message(msg: &AppendMessage) -> bool {
        TIMER_TOPIC == msg.topic()
    }

    pub fn check_if_timer_message(msg: &mut AppendMessage) -> bool {
        if msg.message().delay_time_level() > 0 {
            let properties = msg.message_mut().properties_mut();
            properties.remove(MessageConst::PROPERTY_TIMER_DELIVER_MS);
            properties.remove(MessageConst::PROPERTY_TIMER_DELAY_SEC);
            properties.remove(MessageConst::PROPERTY_TIMER_DELAY_MS);
            return false;
        }
        let properties = msg.message().properties();
        msg.topic() != TIMER_TOPIC
            && properties.get(MessageConst::PROPERTY_TIMER_OUT_MS).is_none()
            && [
                MessageConst::PROPERTY_TIMER_DELIVER_MS,
                MessageConst::PROPERTY_TIMER_DELAY_MS,
                MessageConst::PROPERTY_TIMER_DELAY_SEC,
            ]
            .iter()
            .any(|key| properties.get(key).is_some())
    }

    fn transform_timer_message(
        timer_message_store: Option<&TimerMessageStore>,
        message_store_config: &MessageStoreConfig,
        msg: &mut AppendMessage,
    ) -> Option<PutMessageResult> {
        if is_due_revive_record(msg, current_millis()) {
            return None;
        }
        for property in [
            MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS,
            MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN,
            MessageConst::PROPERTY_TIMER_ID,
            MessageConst::PROPERTY_TIMER_OWNER_EPOCH,
            MessageConst::PROPERTY_TIMER_LANE,
            MessageConst::PROPERTY_TIMER_GENERATION,
            MessageConst::TIMER_ENGINE_TYPE,
            MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
            MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT,
        ] {
            msg.message_mut().properties_mut().remove(property);
        }

        let route = message_store_config.timer_admission_route();
        if !route.admission_open {
            return Some(PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable));
        }
        let Some(max_delay_ms) = route.max_delay_ms() else {
            warn!("reject timer message because timerMaxDelaySec overflows milliseconds");
            return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerMsgIllegal));
        };
        let policy = match TimerPolicySnapshot::try_new(message_store_config.timer_precision_ms, max_delay_ms) {
            Ok(policy) => policy,
            Err(error) => {
                warn!("reject timer message because timer policy is invalid: {error}");
                return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerMsgIllegal));
            }
        };
        let now_ms = current_millis();
        let normalized = match normalize_timer_request_fields(
            msg.message().property(MessageConst::PROPERTY_TIMER_DELAY_SEC),
            msg.message().property(MessageConst::PROPERTY_TIMER_DELAY_MS),
            msg.message().property(MessageConst::PROPERTY_TIMER_DELIVER_MS),
            now_ms,
            policy,
        ) {
            Ok(normalized) => normalized,
            Err(error) => {
                warn!("reject invalid timer message: {error}");
                return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerMsgIllegal));
            }
        };

        if route.rejects_congested_slots
            && timer_message_store.is_some_and(|store| store.is_reject(normalized.timer_out_ms))
        {
            return Some(PutMessageResult::new_default(PutMessageStatus::WheelTimerFlowControl));
        }

        let generation = 0u64;
        let source_identity = msg
            .message()
            .property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(|value| value.to_string())
            .unwrap_or_else(|| {
                format!(
                    "{}:{}:{}:{}",
                    msg.born_timestamp(),
                    msg.topic(),
                    msg.queue_id(),
                    normalized.original_deliver_ms
                )
            });
        let engine = route.engine.as_str();
        let format_version = route.format_version;
        let delivery_token = format!(
            "{engine}:{format_version}:{source_identity}:{}:{generation}",
            normalized.original_deliver_ms
        );
        let policy_fingerprint = policy.fingerprint();
        let topic_value = msg.topic().clone();
        let queue_id = msg.queue_id();
        let properties = msg.message_mut().properties_mut();
        let stamped = [
            (
                MessageConst::PROPERTY_TIMER_OUT_MS,
                cheetah_from_integer(normalized.timer_out_ms),
            ),
            (
                MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS,
                cheetah_from_integer(normalized.original_deliver_ms),
            ),
            (MessageConst::TIMER_ENGINE_TYPE, CheetahString::from_static_str(engine)),
            (
                MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
                cheetah_from_integer(format_version),
            ),
            (
                MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT,
                cheetah_from_integer(policy_fingerprint),
            ),
            (
                MessageConst::PROPERTY_TIMER_GENERATION,
                cheetah_from_integer(generation),
            ),
            (
                MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN,
                CheetahString::from_string(delivery_token),
            ),
            (MessageConst::PROPERTY_REAL_TOPIC, topic_value),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, cheetah_from_integer(queue_id)),
        ]
        .into_iter()
        .try_for_each(|(key, value)| properties.set(key, &value));
        if let Err(error) = stamped {
            return Some(PutMessageResult::new_default(PutMessageStatus::from_property_error(
                error,
            )));
        }
        msg.message_mut().set_topic(CheetahString::from_static_str(TIMER_TOPIC));
        msg.metadata_mut().queue_id = 0;
        None
    }

    /// Transforms a message with delay level into a scheduled message format.
    ///
    /// This function prepares a message for delayed processing by:
    /// 1. Capping the delay time level to the maximum supported level if necessary
    /// 2. Backing up the original topic and queue ID in message properties
    /// 3. Updating the message's topic to the system schedule topic
    /// 4. Setting the queue ID based on the delay time level
    ///
    /// # Arguments
    ///
    /// * `max_delay_level` - Current maximum delay level from the schedule message service
    /// * `msg` - Mutable reference to the message to be transformed
    ///
    /// # Errors
    ///
    /// Returns `TooLong` when the properties cannot take the capped level or the saved route.
    pub fn transform_delay_level_message(max_delay_level: i32, msg: &mut AppendMessage) -> Result<(), PropertyError> {
        if msg.message().delay_time_level() > max_delay_level {
            msg.message_mut().set_delay_time_level(max_delay_level)?;
        }

        // Backup real topic (%RETRY% + consumerGroup for a retry) and queueId.
        let topic_value = msg.topic().clone();
        let queue_id = msg.queue_id();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_REAL_TOPIC, topic_value)?;
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_REAL_QUEUE_ID, cheetah_from_integer(queue_id))?;

        msg.message_mut()
            .set_topic(CheetahString::from_static_str(TopicValidator::RMQ_SYS_SCHEDULE_TOPIC));
        msg.metadata_mut().queue_id = delay_level_to_queue_id(msg.message().delay_time_level());
        Ok(())
    }
}

/// Returns whether `msg` is a POP checkpoint or acknowledgement whose delivery time has passed.
///
/// Such a record goes straight to the revive topic, as in Java: it is either a late one or one the
/// timer is delivering. Rejecting it would lose a late acknowledgement and would stop the revive
/// queue at a checkpoint that cannot be rewritten.
fn is_due_revive_record(msg: &AppendMessage, now_ms: u64) -> bool {
    PopAckConstants::is_start_with_revive_prefix(msg.topic())
        && msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_DELIVER_MS)
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|deliver_ms| deliver_ms <= now_ms)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_store::append::AppendMessage;
    use rocketmq_store::MessageStoreConfig;
    use rocketmq_store::PutMessageStatus;
    use rocketmq_store::TIMER_TOPIC;
    use rocketmq_store_api::TimerEngineId;

    use super::*;

    fn test_append() -> AppendMessage {
        let mut message = rocketmq_model::common::message::message_single::Message::default();
        message.set_topic("test".into());
        AppendMessage::from_request(message, Default::default()).unwrap()
    }

    #[test]
    fn check_inner_batch_returns_message_illegal_when_inner_batch_flag_is_set_but_cq_type_is_not_batch_cq() {
        let topic_config_table = DashMap::new();
        topic_config_table.insert(
            CheetahString::from_static_str("test_topic"),
            Arc::new(TopicConfig::default()),
        );
        let topic_config_table = Arc::new(topic_config_table);
        let mut msg = test_append();
        msg.message_mut().set_topic("test_topic".into());
        msg.metadata_mut().sys_flag = rocketmq_model::message::SysFlag::from_bits(MessageSysFlag::INNER_BATCH_FLAG);

        let result = HookUtils::check_inner_batch(&topic_config_table, &msg);

        assert_eq!(result.unwrap().put_message_status(), PutMessageStatus::MessageIllegal);
    }

    #[test]
    fn transform_timer_message_accepts_future_delivery_by_default_and_rewrites_topic() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let message_store_config = MessageStoreConfig::default();
        let mut msg = test_append();
        let original = CheetahString::from_slice("customer-orders-delayed-delivery");
        msg.message_mut().set_topic(original.clone());
        msg.metadata_mut().queue_id = 3;
        msg.message_mut()
            .put_property(
                MessageConst::PROPERTY_TIMER_DELIVER_MS,
                (current_millis() + 60_000).to_string(),
            )
            .unwrap();

        let result = HookUtils::transform_timer_message(Some(&timer_message_store), &message_store_config, &mut msg);

        assert!(
            result.is_none(),
            "future timer message should be accepted under default config"
        );
        assert_eq!(msg.topic().as_str(), TIMER_TOPIC);
        assert_eq!(msg.queue_id(), 0);
        let real_topic = msg.message().property(MessageConst::PROPERTY_REAL_TOPIC).unwrap();
        assert_eq!(real_topic, original.as_str());
        let stored = msg.message().properties();
        assert!(std::ptr::eq(
            real_topic,
            stored.get(MessageConst::PROPERTY_REAL_TOPIC).unwrap()
        ));
        assert_eq!(msg.message().property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("3"));
        assert!(msg.message().property(MessageConst::PROPERTY_TIMER_OUT_MS).is_some());
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS)
            .is_some());
        assert_eq!(
            msg.message().property(MessageConst::TIMER_ENGINE_TYPE),
            Some(MessageConst::TIMER_ENGINE_FILE_TIME_WHEEL)
        );
        assert_eq!(
            msg.message().property(MessageConst::PROPERTY_TIMER_FORMAT_VERSION),
            Some("1")
        );
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT)
            .is_some());
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
            .is_some());
    }

    #[test]
    fn transform_timer_message_accepts_timer_delay_ms_and_preserves_real_queue_id() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let message_store_config = MessageStoreConfig::default();
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("delay_ms_topic"));
        msg.metadata_mut().queue_id = 7;
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "1500")
            .unwrap();

        let result = HookUtils::transform_timer_message(Some(&timer_message_store), &message_store_config, &mut msg);

        assert!(result.is_none());
        assert_eq!(msg.topic().as_str(), TIMER_TOPIC);
        assert_eq!(msg.queue_id(), 0);
        assert_eq!(
            msg.message().property(MessageConst::PROPERTY_REAL_TOPIC),
            Some("delay_ms_topic")
        );
        assert_eq!(msg.message().property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("7"));
        assert!(msg.message().property(MessageConst::PROPERTY_TIMER_OUT_MS).is_some());
    }

    #[test]
    fn transform_timer_message_accepts_timer_delay_sec_within_max_delay() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let message_store_config = MessageStoreConfig {
            timer_max_delay_sec: 10,
            ..MessageStoreConfig::default()
        };
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("delay_sec_topic"));
        msg.metadata_mut().queue_id = 2;
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_SEC, "1")
            .unwrap();

        let result = HookUtils::transform_timer_message(Some(&timer_message_store), &message_store_config, &mut msg);

        assert!(result.is_none());
        assert_eq!(msg.topic().as_str(), TIMER_TOPIC);
        assert_eq!(msg.message().property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("2"));
        assert!(msg.message().property(MessageConst::PROPERTY_TIMER_OUT_MS).is_some());
    }

    #[test]
    fn transform_timer_message_rejects_delay_ms_beyond_max_delay_boundary() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let message_store_config = MessageStoreConfig {
            timer_max_delay_sec: 1,
            ..MessageStoreConfig::default()
        };
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("too_far_topic"));
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "2000")
            .unwrap();

        let result = HookUtils::transform_timer_message(Some(&timer_message_store), &message_store_config, &mut msg);

        assert_eq!(
            result.unwrap().put_message_status(),
            PutMessageStatus::WheelTimerMsgIllegal
        );
        assert_eq!(msg.topic().as_str(), "too_far_topic");
    }

    #[test]
    fn transform_timer_message_rejects_invalid_input_and_zero_precision_without_panicking() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let mut invalid_value = test_append();
        invalid_value
            .message_mut()
            .set_topic(CheetahString::from_static_str("invalid-timer"));
        invalid_value
            .message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_SEC, "not-a-number")
            .unwrap();
        assert_eq!(
            HookUtils::transform_timer_message(
                Some(&timer_message_store),
                &MessageStoreConfig::default(),
                &mut invalid_value,
            )
            .unwrap()
            .put_message_status(),
            PutMessageStatus::WheelTimerMsgIllegal
        );

        let mut zero_precision = test_append();
        zero_precision
            .message_mut()
            .set_topic(CheetahString::from_static_str("zero-precision"));
        zero_precision
            .message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "1000")
            .unwrap();
        let config = MessageStoreConfig {
            timer_precision_ms: 0,
            ..MessageStoreConfig::default()
        };
        assert_eq!(
            HookUtils::transform_timer_message(Some(&timer_message_store), &config, &mut zero_precision)
                .unwrap()
                .put_message_status(),
            PutMessageStatus::WheelTimerMsgIllegal
        );
    }

    #[test]
    fn check_if_timer_message_prefers_fixed_delay_and_strips_timer_properties() {
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("fixed_delay_topic"));
        msg.message_mut().set_delay_time_level(3).unwrap();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "1000")
            .unwrap();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_SEC, "1")
            .unwrap();
        msg.message_mut()
            .put_property(
                MessageConst::PROPERTY_TIMER_DELIVER_MS,
                (current_millis() + 5_000).to_string(),
            )
            .unwrap();

        let is_timer = HookUtils::check_if_timer_message(&mut msg);

        assert!(!is_timer);
        assert_eq!(msg.message().delay_time_level(), 3);
        assert!(msg.message().property(MessageConst::PROPERTY_TIMER_DELAY_MS).is_none());
        assert!(msg.message().property(MessageConst::PROPERTY_TIMER_DELAY_SEC).is_none());
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_DELIVER_MS)
            .is_none());
    }

    #[test]
    fn handle_schedule_message_rejects_timer_message_when_timer_wheel_is_disabled() {
        let message_store_config = MessageStoreConfig::default();
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("timer_topic"));
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "1000")
            .unwrap();

        let result = HookUtils::handle_schedule_message(&message_store_config, None, 18, &mut msg);

        assert_eq!(
            result.unwrap().put_message_status(),
            PutMessageStatus::WheelTimerNotEnable
        );
    }

    fn extended_admission_config(admission_enable: bool) -> MessageStoreConfig {
        MessageStoreConfig {
            timer_store_mode: TimerStoreMode::ExtendedTimeline,
            timer_extended_admission_enable: admission_enable,
            timer_extended_admission_horizon_days: 30,
            ..MessageStoreConfig::default()
        }
    }

    fn timer_message_due_in(delay_ms: u64) -> AppendMessage {
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("test_topic"));
        msg.message_mut()
            .put_property(
                MessageConst::PROPERTY_TIMER_DELIVER_MS,
                (current_millis() + delay_ms).to_string(),
            )
            .unwrap();
        msg
    }

    #[test]
    fn extended_route_admits_its_horizon_and_stamps_its_engine() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        // Ten days is beyond the Java-compatible three days but inside the 30-day horizon.
        let mut msg = timer_message_due_in(10 * 86_400_000);

        let result =
            HookUtils::transform_timer_message(Some(&timer_message_store), &extended_admission_config(true), &mut msg);

        assert!(result.is_none());
        assert_eq!(
            msg.message().property(MessageConst::TIMER_ENGINE_TYPE),
            Some(MessageConst::TIMER_ENGINE_ROCKSDB_TIMELINE)
        );
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
            .is_some_and(|token| token.starts_with("R:1:")));

        let mut beyond_horizon = timer_message_due_in(31 * 86_400_000);
        assert_eq!(
            HookUtils::transform_timer_message(
                Some(&timer_message_store),
                &extended_admission_config(true),
                &mut beyond_horizon
            )
            .map(|result| result.put_message_status()),
            Some(PutMessageStatus::WheelTimerMsgIllegal)
        );
    }

    #[test]
    fn native_route_admits_its_horizon_and_stamps_its_engine() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let native_config = MessageStoreConfig {
            timer_store_mode: TimerStoreMode::Native,
            ..MessageStoreConfig::default()
        };
        // A year is beyond every other engine's horizon but inside the native 400 days.
        let mut msg = timer_message_due_in(365 * 86_400_000);

        let result = HookUtils::transform_timer_message(Some(&timer_message_store), &native_config, &mut msg);

        assert!(result.is_none());
        assert_eq!(
            msg.message().property(MessageConst::TIMER_ENGINE_TYPE),
            Some(TimerEngineId::Native.as_str())
        );
        assert!(msg
            .message()
            .property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
            .is_some_and(|token| token.starts_with("N:1:")));

        let mut beyond_horizon = timer_message_due_in(401 * 86_400_000);
        assert_eq!(
            HookUtils::transform_timer_message(Some(&timer_message_store), &native_config, &mut beyond_horizon)
                .map(|result| result.put_message_status()),
            Some(PutMessageStatus::WheelTimerMsgIllegal)
        );
    }

    #[test]
    fn extended_route_rejects_timers_while_its_admission_is_closed() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let mut msg = timer_message_due_in(60_000);

        let result =
            HookUtils::transform_timer_message(Some(&timer_message_store), &extended_admission_config(false), &mut msg);

        assert_eq!(
            result.map(|result| result.put_message_status()),
            Some(PutMessageStatus::ServiceNotAvailable)
        );
    }

    #[test]
    fn extended_route_admits_timers_without_the_file_timer_wheel() {
        // An Extended store refuses to load with the file timer wheel enabled.
        let config = MessageStoreConfig {
            timer_wheel_enable: false,
            ..extended_admission_config(true)
        };
        let mut msg = timer_message_due_in(60_000);

        let result = HookUtils::handle_schedule_message(&config, None, 18, &mut msg);

        assert!(result.is_none(), "the timer is admitted");
        assert_eq!(msg.topic().as_str(), TIMER_TOPIC);
        assert_eq!(
            msg.message().property(MessageConst::TIMER_ENGINE_TYPE),
            Some(TimerEngineId::ExtendedTimeline.as_str())
        );
    }

    #[test]
    fn due_revive_records_skip_the_timer_while_user_messages_are_rejected() {
        let timer_message_store = TimerMessageStore::new_empty(crate::test_service_context("timer-store"));
        let config = MessageStoreConfig {
            timer_wheel_enable: true,
            ..MessageStoreConfig::default()
        };
        let revive_topic = CheetahString::from_string(PopAckConstants::build_cluster_revive_topic("test"));
        let record = |topic: &CheetahString, deliver_ms: u64| {
            let mut msg = test_append();
            msg.message_mut().set_topic(topic.clone());
            msg.message_mut()
                .put_property(MessageConst::PROPERTY_TIMER_DELIVER_MS, deliver_ms.to_string())
                .unwrap();
            msg
        };

        let mut due = record(&revive_topic, current_millis() - 1);
        assert!(HookUtils::handle_schedule_message(&config, Some(&timer_message_store), 18, &mut due).is_none());
        assert_eq!(due.topic(), &revive_topic);

        let mut pending = record(&revive_topic, current_millis() + 60_000);
        assert!(HookUtils::handle_schedule_message(&config, Some(&timer_message_store), 18, &mut pending).is_none());
        assert_eq!(pending.topic().as_str(), TIMER_TOPIC);

        let mut user = record(&CheetahString::from_static_str("test_topic"), current_millis() - 1);
        assert_eq!(
            HookUtils::handle_schedule_message(&config, Some(&timer_message_store), 18, &mut user)
                .map(|result| result.put_message_status()),
            Some(PutMessageStatus::WheelTimerMsgIllegal)
        );
    }

    #[test]
    fn handle_schedule_message_rejects_timer_message_when_timer_store_is_unavailable() {
        let message_store_config = MessageStoreConfig {
            timer_wheel_enable: true,
            ..MessageStoreConfig::default()
        };
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("timer_topic"));
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DELAY_MS, "1000")
            .unwrap();

        let result = HookUtils::handle_schedule_message(&message_store_config, None, 18, &mut msg);

        assert_eq!(
            result.unwrap().put_message_status(),
            PutMessageStatus::WheelTimerNotEnable
        );
    }

    #[test]
    fn handle_schedule_message_uses_current_max_delay_level_and_rewrites_destination() {
        let message_store_config = MessageStoreConfig::default();
        let mut msg = test_append();
        msg.message_mut()
            .set_topic(CheetahString::from_static_str("delay_topic"));
        msg.metadata_mut().queue_id = 4;
        msg.message_mut().set_delay_time_level(12).unwrap();

        let result = HookUtils::handle_schedule_message(&message_store_config, None, 3, &mut msg);

        assert!(result.is_none());
        assert_eq!(msg.message().delay_time_level(), 3);
        assert_eq!(msg.topic().as_str(), TopicValidator::RMQ_SYS_SCHEDULE_TOPIC);
        assert_eq!(msg.queue_id(), delay_level_to_queue_id(3));
        assert_eq!(
            msg.message().property(MessageConst::PROPERTY_REAL_TOPIC),
            Some("delay_topic")
        );
        assert_eq!(msg.message().property(MessageConst::PROPERTY_REAL_QUEUE_ID), Some("4"));
    }
}
