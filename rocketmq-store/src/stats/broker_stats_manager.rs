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

use std::fmt::Write;
use std::sync::Arc;

use crate::config::store_runtime_config::StoreRuntimeConfig;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_observability::statistics::state_getter::StateGetter;
use rocketmq_observability::statistics::statistics_item::StatisticsItem;
use rocketmq_observability::statistics::statistics_item_formatter::StatisticsItemFormatter;
use rocketmq_observability::statistics::statistics_item_printer::StatisticsItemPrinter;
use rocketmq_observability::statistics::statistics_item_scheduled_printer::StatisticsItemScheduledPrinter;
use rocketmq_observability::statistics::statistics_item_state_getter::StatisticsItemStateGetter;
use rocketmq_observability::statistics::statistics_kind_meta::StatisticsKindMeta;
use rocketmq_observability::statistics::statistics_manager::StatisticsManager;
use rocketmq_observability::stats::moment_stats_item_set::MomentStatsItemSet;
use rocketmq_observability::stats::push_topic_group_key;
use rocketmq_observability::stats::stats_item::StatsItem;
use rocketmq_observability::stats::stats_item_set::StatsItemSet;
use rocketmq_observability::stats::with_stats_key;
use rocketmq_observability::stats::Stats;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::RuntimeResult;
use rocketmq_runtime::ScheduledExecutionPolicy;
use rocketmq_runtime::ScheduledTaskConfig;
use rocketmq_runtime::ScheduledTaskGroup;
use rocketmq_runtime::ScheduledTaskRegistrationStatus;
use rocketmq_runtime::TaskGroup;
use tokio::time::Duration;
use tracing::info;
use tracing::warn;

mod hot_path;

use hot_path::add_kept;
use hot_path::ClusterStatsItems;
use hot_path::HotStatsSets;

const SCHEDULED_TASK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct BrokerStatsManager {
    stats_table: Arc<DashMap<String, StatsItemSet>>,
    /// Sets of `stats_table` used per message, resolved by [`Self::init`].
    hot_sets: HotStatsSets,
    cluster_items: ClusterStatsItems,
    manager_id: u64,
    cluster_name: String,
    enable_queue_stat: bool,
    moment_stats_item_set_fall_size: Option<Arc<MomentStatsItemSet>>,
    moment_stats_item_set_fall_time: Option<Arc<MomentStatsItemSet>>,
    account_stat_manager: StatisticsManager,
    producer_state_getter: Option<Arc<dyn StateGetter>>,
    consumer_state_getter: Option<Arc<dyn StateGetter>>,
    broker_config: Option<Arc<StoreRuntimeConfig>>,
    sampling: Option<ScheduledTaskGroup>,
    parent_task_group: TaskGroup,
}

impl BrokerStatsManager {
    pub const ACCOUNT_AUTH_FAILED: &'static str = "AUTH_FAILED";
    pub const ACCOUNT_AUTH_TYPE: &'static str = "AUTH_TYPE";
    pub const ACCOUNT_OWNER_PARENT: &'static str = "OWNER_PARENT";
    pub const ACCOUNT_OWNER_SELF: &'static str = "OWNER_SELF";
    pub const ACCOUNT_RCV: &'static str = "RCV";
    pub const ACCOUNT_REV_REJ: &'static str = "RCV_REJ";
    pub const ACCOUNT_SEND: &'static str = "SEND";
    pub const ACCOUNT_SEND_BACK: &'static str = "SEND_BACK";
    pub const ACCOUNT_SEND_BACK_TO_DLQ: &'static str = "SEND_BACK_TO_DLQ";
    pub const ACCOUNT_SEND_REJ: &'static str = "SEND_REJ";
    pub const ACCOUNT_STAT_INVERTAL: u64 = 60 * 1000;
    pub const BROKER_ACK_NUMS: &'static str = "BROKER_ACK_NUMS";
    pub const BROKER_CK_NUMS: &'static str = "BROKER_CK_NUMS";
    pub const BROKER_GET_NUMS_WITHOUT_SYSTEM_TOPIC: &'static str = "BROKER_GET_NUMS_WITHOUT_SYSTEM_TOPIC";
    pub const BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC: &'static str = "BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC";
    pub const CHANNEL_ACTIVITY: &'static str = "CHANNEL_ACTIVITY";
    pub const CHANNEL_ACTIVITY_CLOSE: &'static str = "CLOSE";
    pub const CHANNEL_ACTIVITY_CONNECT: &'static str = "CONNECT";
    pub const CHANNEL_ACTIVITY_EXCEPTION: &'static str = "EXCEPTION";
    pub const CHANNEL_ACTIVITY_IDLE: &'static str = "IDLE";
    pub const COMMERCIAL_MSG_NUM: &'static str = "COMMERCIAL_MSG_NUM";
    pub const COMMERCIAL_OWNER: &'static str = "Owner";
    // Consumer Register Time
    pub const CONSUMER_REGISTER_TIME: &'static str = "CONSUMER_REGISTER_TIME";
    pub const DLQ_PUT_NUMS: &'static str = "DLQ_PUT_NUMS";
    pub const FAILURE_MSG_NUM: &'static str = "FAILURE_MSG_NUM";
    pub const FAILURE_MSG_SIZE: &'static str = "FAILURE_MSG_SIZE";
    pub const FAILURE_REQ_NUM: &'static str = "FAILURE_REQ_NUM";
    pub const GROUP_ACK_NUMS: &'static str = "GROUP_ACK_NUMS";
    pub const GROUP_CK_NUMS: &'static str = "GROUP_CK_NUMS";
    pub const INNER_RT: &'static str = "INNER_RT";
    pub const MSG_NUM: &'static str = "MSG_NUM";
    pub const MSG_SIZE: &'static str = "MSG_SIZE";
    // Producer Register Time
    pub const PRODUCER_REGISTER_TIME: &'static str = "PRODUCER_REGISTER_TIME";
    pub const RT: &'static str = "RT";
    pub const SNDBCK2DLQ_TIMES: &'static str = "SNDBCK2DLQ_TIMES";
    pub const SUCCESS_MSG_NUM: &'static str = "SUCCESS_MSG_NUM";
    pub const SUCCESS_MSG_SIZE: &'static str = "SUCCESS_MSG_SIZE";
    pub const SUCCESS_REQ_NUM: &'static str = "SUCCESS_REQ_NUM";
    pub const TOPIC_PUT_LATENCY: &'static str = "TOPIC_PUT_LATENCY";
}

impl BrokerStatsManager {
    #[inline]
    pub fn start(&self) {
        if let Some(sampling) = &self.sampling {
            self.start_sampling_tasks(sampling);
            info!("BrokerStatsManager started with scheduled tasks");
        } else {
            warn!("Statistics sampling is not enabled, sampling tasks not started");
        }
    }

    /// Start all periodic sampling tasks
    fn start_sampling_tasks(&self, sampling: &ScheduledTaskGroup) {
        // Task 1: Sample every 10 seconds for minute-level statistics
        let stats_table = Arc::clone(&self.stats_table);
        let registration = sampling.schedule(
            ScheduledTaskConfig::fixed_rate_no_overlap("broker.stats.sample-seconds", Duration::from_secs(10)),
            ScheduledExecutionPolicy::default(),
            move || {
                let stats_table = Arc::clone(&stats_table);
                async move {
                    Self::sample_stats_table_in_seconds(&stats_table);
                }
            },
        );
        Self::track_sampling_task(registration, "sample_stats_table_in_seconds");

        // Task 2: Sample every 10 minutes for hour-level statistics
        let stats_table = Arc::clone(&self.stats_table);
        let registration = sampling.schedule(
            ScheduledTaskConfig::fixed_rate_no_overlap("broker.stats.sample-minutes", Duration::from_secs(600)),
            ScheduledExecutionPolicy::default(),
            move || {
                let stats_table = Arc::clone(&stats_table);
                async move {
                    Self::sample_stats_table_in_minutes(&stats_table);
                }
            },
        );
        Self::track_sampling_task(registration, "sample_stats_table_in_minutes");

        // Task 3: Sample every hour for day-level statistics
        let stats_table = Arc::clone(&self.stats_table);
        let registration = sampling.schedule(
            ScheduledTaskConfig::fixed_rate_no_overlap("broker.stats.sample-hours", Duration::from_secs(3600)),
            ScheduledExecutionPolicy::default(),
            move || {
                let stats_table = Arc::clone(&stats_table);
                async move {
                    Self::sample_stats_table_in_hours(&stats_table);
                }
            },
        );
        Self::track_sampling_task(registration, "sample_stats_table_in_hours");

        // Task 4: Clean up expired stats every 10 minutes
        let stats_table = Arc::clone(&self.stats_table);
        let max_stats_idle_time_in_minutes = self
            .broker_config
            .as_ref()
            .map_or(-1, |config| config.max_stats_idle_time_in_minutes);
        let registration = sampling.schedule(
            ScheduledTaskConfig::fixed_rate_no_overlap("broker.stats.cleanup-expired", Duration::from_secs(600))
                .with_initial_delay(Duration::from_secs(600)),
            ScheduledExecutionPolicy::default(),
            move || {
                let stats_table = Arc::clone(&stats_table);
                async move {
                    Self::clean_all_resource(&stats_table, max_stats_idle_time_in_minutes, current_millis());
                }
            },
        );
        Self::track_sampling_task(registration, "cleanup_expired_stats");

        info!(
            "Started {} scheduled tasks for BrokerStatsManager",
            sampling.snapshot().len()
        );
    }

    fn track_sampling_task(registration: RuntimeResult<ScheduledTaskRegistrationStatus>, task_name: &str) {
        if let Err(error) = registration {
            warn!("Failed to start BrokerStatsManager scheduled task {task_name}: {error}");
        }
    }

    fn sample_stats_table_in_seconds(stats_table: &DashMap<String, StatsItemSet>) {
        for entry in stats_table.iter() {
            entry.value().sampling_in_seconds();
        }
    }

    fn sample_stats_table_in_minutes(stats_table: &DashMap<String, StatsItemSet>) {
        for entry in stats_table.iter() {
            entry.value().sampling_in_minutes();
        }
    }

    /// Stats sets whose items are keyed by topic or group, so they keep growing as topics
    /// and groups come and go unless idle items are evicted.
    const NEED_CLEAN_STATS_SET: [&'static str; 6] = [
        Stats::TOPIC_PUT_NUMS,
        Stats::TOPIC_PUT_SIZE,
        Stats::GROUP_GET_NUMS,
        Stats::GROUP_GET_SIZE,
        Stats::SNDBCK_PUT_NUMS,
        Stats::GROUP_GET_LATENCY,
    ];

    /// Negative values disable eviction. Values from 0 through 10 select 30 minutes.
    /// Larger values are used as configured.
    fn effective_max_stats_idle_minutes(max_stats_idle_time_in_minutes: i32) -> Option<u64> {
        match max_stats_idle_time_in_minutes {
            minutes if minutes < 0 => None,
            0..=10 => Some(30),
            minutes => Some(minutes as u64),
        }
    }

    /// Whether the cleanup task evicts idle items, which the put path has to coordinate with.
    fn idle_eviction_enabled(&self) -> bool {
        self.broker_config
            .as_ref()
            .is_some_and(|config| config.max_stats_idle_time_in_minutes >= 0)
    }

    /// Evicts the items of [`Self::NEED_CLEAN_STATS_SET`] that, at `now_ms`, have been idle for
    /// longer than the limit `maxStatsIdleTimeInMinutes` maps to.
    fn clean_all_resource(
        stats_table: &DashMap<String, StatsItemSet>,
        max_stats_idle_time_in_minutes: i32,
        now_ms: u64,
    ) {
        let Some(max_idle_minutes) = Self::effective_max_stats_idle_minutes(max_stats_idle_time_in_minutes) else {
            return;
        };
        info!("Cleaning statistics items idle for more than {max_idle_minutes} minutes");
        for stats_name in Self::NEED_CLEAN_STATS_SET {
            if let Some(stats_item_set) = stats_table.get(stats_name) {
                stats_item_set.clean_resource_at(now_ms, max_idle_minutes);
            }
        }
    }

    fn sample_stats_table_in_hours(stats_table: &DashMap<String, StatsItemSet>) {
        for entry in stats_table.iter() {
            entry.value().sampling_in_hours();
        }
    }

    #[inline]
    pub fn new(broker_config: Arc<StoreRuntimeConfig>, parent_task_group: TaskGroup) -> Self {
        Self::build(broker_config, None, parent_task_group)
    }

    /// Creates a manager whose [`Self::start`] also runs the periodic sampling
    /// schedules, in their own child of `parent_task_group`.
    ///
    /// Sampling stays off, with a warning, if `parent_task_group` no longer
    /// accepts children.
    #[inline]
    pub fn new_with_sampling(broker_config: Arc<StoreRuntimeConfig>, parent_task_group: TaskGroup) -> Self {
        let sampling = match parent_task_group.try_child("broker.statistics.sampling") {
            Ok(group) => Some(ScheduledTaskGroup::new(group)),
            Err(error) => {
                warn!("Statistics sampling is disabled: {error}");
                None
            }
        };
        Self::build(broker_config, sampling, parent_task_group)
    }

    fn build(
        broker_config: Arc<StoreRuntimeConfig>,
        sampling: Option<ScheduledTaskGroup>,
        parent_task_group: TaskGroup,
    ) -> Self {
        let stats_table = Arc::new(DashMap::new());
        let enable_queue_stat = broker_config.enable_detail_stat;
        let cluster_name = broker_config.broker_identity.broker_cluster_name.to_string();
        let mut broker_stats_manager = BrokerStatsManager {
            stats_table,
            hot_sets: HotStatsSets::default(),
            cluster_items: ClusterStatsItems::default(),
            manager_id: hot_path::next_manager_id(),
            cluster_name,
            enable_queue_stat,
            moment_stats_item_set_fall_size: None,
            moment_stats_item_set_fall_time: None,
            account_stat_manager: StatisticsManager::new(parent_task_group.clone()),
            producer_state_getter: None,
            consumer_state_getter: None,
            broker_config: Some(broker_config),
            sampling,
            parent_task_group,
        };
        broker_stats_manager.init();
        broker_stats_manager
    }

    #[inline]
    pub fn new_with_name(
        broker_config: Arc<StoreRuntimeConfig>,
        cluster_name: String,
        enable_queue_stat: bool,
        parent_task_group: TaskGroup,
    ) -> Self {
        let stats_table = Arc::new(DashMap::new());
        let mut broker_stats_manager = BrokerStatsManager {
            stats_table,
            hot_sets: HotStatsSets::default(),
            cluster_items: ClusterStatsItems::default(),
            manager_id: hot_path::next_manager_id(),
            cluster_name,
            enable_queue_stat,
            moment_stats_item_set_fall_size: None,
            moment_stats_item_set_fall_time: None,
            account_stat_manager: StatisticsManager::new(parent_task_group.clone()),
            producer_state_getter: None,
            consumer_state_getter: None,
            broker_config: Some(broker_config),
            sampling: None,
            parent_task_group,
        };
        broker_stats_manager.init();
        broker_stats_manager
    }

    #[inline]
    pub fn init(&mut self) {
        self.moment_stats_item_set_fall_size = Some(Arc::new(MomentStatsItemSet::new(
            Stats::GROUP_GET_FALL_SIZE.to_string(),
            self.parent_task_group.clone(),
        )));

        self.moment_stats_item_set_fall_time = Some(Arc::new(MomentStatsItemSet::new(
            Stats::GROUP_GET_FALL_TIME.to_string(),
            self.parent_task_group.clone(),
        )));

        let enable_queue_stat = self.enable_queue_stat;

        if enable_queue_stat {
            self.stats_table.insert(
                Stats::QUEUE_PUT_NUMS.to_string(),
                StatsItemSet::new(Stats::QUEUE_PUT_NUMS.to_string()),
            );
            self.stats_table.insert(
                Stats::QUEUE_PUT_SIZE.to_string(),
                StatsItemSet::new(Stats::QUEUE_PUT_SIZE.to_string()),
            );
            self.stats_table.insert(
                Stats::QUEUE_GET_NUMS.to_string(),
                StatsItemSet::new(Stats::QUEUE_GET_NUMS.to_string()),
            );
            self.stats_table.insert(
                Stats::QUEUE_GET_SIZE.to_string(),
                StatsItemSet::new(Stats::QUEUE_GET_SIZE.to_string()),
            );
        }

        self.stats_table.insert(
            Stats::TOPIC_PUT_NUMS.to_string(),
            StatsItemSet::new(Stats::TOPIC_PUT_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::TOPIC_PUT_SIZE.to_string(),
            StatsItemSet::new(Stats::TOPIC_PUT_SIZE.to_string()),
        );
        self.stats_table.insert(
            Stats::GROUP_GET_NUMS.to_string(),
            StatsItemSet::new(Stats::GROUP_GET_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::GROUP_GET_SIZE.to_string(),
            StatsItemSet::new(Stats::GROUP_GET_SIZE.to_string()),
        );
        self.stats_table.insert(
            Self::GROUP_ACK_NUMS.to_string(),
            StatsItemSet::new(Self::GROUP_ACK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Self::GROUP_CK_NUMS.to_string(),
            StatsItemSet::new(Self::GROUP_CK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::GROUP_GET_LATENCY.to_string(),
            StatsItemSet::new(Stats::GROUP_GET_LATENCY.to_string()),
        );
        self.stats_table.insert(
            Self::TOPIC_PUT_LATENCY.to_string(),
            StatsItemSet::new(Self::TOPIC_PUT_LATENCY.to_string()),
        );
        self.stats_table.insert(
            Stats::SNDBCK_PUT_NUMS.to_string(),
            StatsItemSet::new(Stats::SNDBCK_PUT_NUMS.to_string()),
        );
        self.stats_table.insert(
            Self::DLQ_PUT_NUMS.to_string(),
            StatsItemSet::new(Self::DLQ_PUT_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::BROKER_PUT_NUMS.to_string(),
            StatsItemSet::new(Stats::BROKER_PUT_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::BROKER_GET_NUMS.to_string(),
            StatsItemSet::new(Stats::BROKER_GET_NUMS.to_string()),
        );
        self.stats_table.insert(
            Self::BROKER_ACK_NUMS.to_string(),
            StatsItemSet::new(Self::BROKER_ACK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Self::BROKER_CK_NUMS.to_string(),
            StatsItemSet::new(Self::BROKER_CK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Self::BROKER_GET_NUMS_WITHOUT_SYSTEM_TOPIC.to_string(),
            StatsItemSet::new(Self::BROKER_GET_NUMS_WITHOUT_SYSTEM_TOPIC.to_string()),
        );
        self.stats_table.insert(
            Self::BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC.to_string(),
            StatsItemSet::new(Self::BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC.to_string()),
        );
        self.stats_table.insert(
            Stats::GROUP_GET_FROM_DISK_NUMS.to_string(),
            StatsItemSet::new(Stats::GROUP_GET_FROM_DISK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::GROUP_GET_FROM_DISK_SIZE.to_string(),
            StatsItemSet::new(Stats::GROUP_GET_FROM_DISK_SIZE.to_string()),
        );
        self.stats_table.insert(
            Stats::BROKER_GET_FROM_DISK_NUMS.to_string(),
            StatsItemSet::new(Stats::BROKER_GET_FROM_DISK_NUMS.to_string()),
        );
        self.stats_table.insert(
            Stats::BROKER_GET_FROM_DISK_SIZE.to_string(),
            StatsItemSet::new(Stats::BROKER_GET_FROM_DISK_SIZE.to_string()),
        );
        self.stats_table.insert(
            Self::SNDBCK2DLQ_TIMES.to_string(),
            StatsItemSet::new(Self::SNDBCK2DLQ_TIMES.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_SEND_TIMES.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_SEND_TIMES.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_RCV_TIMES.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_RCV_TIMES.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_SEND_SIZE.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_SEND_SIZE.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_RCV_SIZE.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_RCV_SIZE.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_RCV_EPOLLS.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_RCV_EPOLLS.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_SNDBCK_TIMES.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_SNDBCK_TIMES.to_string()),
        );
        self.stats_table.insert(
            Stats::COMMERCIAL_PERM_FAILURES.to_string(),
            StatsItemSet::new(Stats::COMMERCIAL_PERM_FAILURES.to_string()),
        );
        self.stats_table.insert(
            Self::CONSUMER_REGISTER_TIME.to_string(),
            StatsItemSet::new(Self::CONSUMER_REGISTER_TIME.to_string()),
        );
        self.stats_table.insert(
            Self::PRODUCER_REGISTER_TIME.to_string(),
            StatsItemSet::new(Self::PRODUCER_REGISTER_TIME.to_string()),
        );
        self.stats_table.insert(
            Self::CHANNEL_ACTIVITY.to_string(),
            StatsItemSet::new(Self::CHANNEL_ACTIVITY.to_string()),
        );
        self.hot_sets = HotStatsSets::resolve(&self.stats_table);
        self.cluster_items = ClusterStatsItems::resolve(&self.hot_sets, &self.cluster_name);

        let formatter = StatisticsItemFormatter;

        self.account_stat_manager.set_brief_meta(vec![
            (Self::RT.to_string(), vec![vec![50, 50], vec![100, 10], vec![1000, 10]]),
            (
                Self::INNER_RT.to_string(),
                vec![vec![50, 50], vec![100, 10], vec![1000, 10]],
            ),
        ]);

        let item_names = vec![
            Self::MSG_NUM,
            Self::SUCCESS_MSG_NUM,
            Self::FAILURE_MSG_NUM,
            Self::COMMERCIAL_MSG_NUM,
            Self::SUCCESS_REQ_NUM,
            Self::FAILURE_REQ_NUM,
            Self::MSG_SIZE,
            Self::SUCCESS_MSG_SIZE,
            Self::FAILURE_MSG_SIZE,
            Self::RT,
            Self::INNER_RT,
        ];

        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_SEND,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));
        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_RCV,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));
        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_SEND_BACK,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));
        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_SEND_BACK_TO_DLQ,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));
        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_SEND_REJ,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));
        self.account_stat_manager
            .add_statistics_kind_meta(create_statistics_kind_meta(
                Self::ACCOUNT_REV_REJ,
                item_names.clone(),
                &formatter,
                Self::ACCOUNT_STAT_INVERTAL,
                self.broker_config.as_ref().expect("Broker config must be initialized"),
            ));

        struct DefaultStatisticsItemStateGetter {
            producer_state_getter: Option<Arc<dyn StateGetter>>,
            consumer_state_getter: Option<Arc<dyn StateGetter>>,
        }
        impl StatisticsItemStateGetter for DefaultStatisticsItemStateGetter {
            #[inline]
            fn online(&self, item: &StatisticsItem) -> bool {
                let vec = split_account_stat_key(item.stat_object());
                if vec.is_empty() || vec.len() < 4 {
                    return false;
                }
                let instance_id = CheetahString::from_slice(vec[1]);
                let topic = CheetahString::from_slice(vec[2]);
                let group = CheetahString::from_slice(vec[3]);
                let kind = item.stat_kind();
                if BrokerStatsManager::ACCOUNT_SEND == kind || BrokerStatsManager::ACCOUNT_SEND_REJ == kind {
                    self.producer_state_getter
                        .as_ref()
                        .unwrap()
                        .online(&instance_id, &group, &topic);
                } else if BrokerStatsManager::ACCOUNT_RCV == kind
                    || BrokerStatsManager::ACCOUNT_SEND_BACK == kind
                    || BrokerStatsManager::ACCOUNT_SEND_BACK_TO_DLQ == kind
                    || BrokerStatsManager::ACCOUNT_REV_REJ == kind
                {
                    self.consumer_state_getter
                        .as_ref()
                        .unwrap()
                        .online(&instance_id, &group, &topic);
                }

                false
            }
        }

        self.account_stat_manager
            .set_statistics_item_state_getter(Arc::new(DefaultStatisticsItemStateGetter {
                producer_state_getter: self.producer_state_getter.clone(),
                consumer_state_getter: self.consumer_state_getter.clone(),
            }));
    }

    #[inline]
    pub fn set_producer_state_getter(&mut self, state_getter: Arc<dyn StateGetter>) {
        self.producer_state_getter = Some(state_getter);
    }

    #[inline]
    pub fn set_consumer_state_getter(&mut self, state_getter: Arc<dyn StateGetter>) {
        self.consumer_state_getter = Some(state_getter);
    }

    /// Returns the table of item sets by statistics name.
    ///
    /// The sets are fixed by [`Self::init`]: the per-message updates write through sets resolved
    /// then, so a set inserted into the table later is not updated by them.
    #[inline]
    pub fn get_stats_table(&self) -> Arc<DashMap<String, StatsItemSet>> {
        Arc::clone(&self.stats_table)
    }

    #[inline]
    pub fn get_cluster_name(&self) -> &str {
        &self.cluster_name
    }

    #[inline]
    pub fn get_enable_queue_stat(&self) -> bool {
        self.enable_queue_stat
    }

    #[inline]
    pub fn get_moment_stats_item_set_fall_size(&self) -> Option<Arc<MomentStatsItemSet>> {
        self.moment_stats_item_set_fall_size.clone()
    }

    #[inline]
    pub fn get_moment_stats_item_set_fall_time(&self) -> Option<Arc<MomentStatsItemSet>> {
        self.moment_stats_item_set_fall_time.clone()
    }

    #[inline]
    pub fn get_broker_puts_num_without_system_topic(&self) -> u64 {
        self.current_stats_value(Self::BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC, &self.cluster_name)
    }

    #[inline]
    pub fn get_broker_gets_num_without_system_topic(&self) -> u64 {
        self.current_stats_value(Self::BROKER_GET_NUMS_WITHOUT_SYSTEM_TOPIC, &self.cluster_name)
    }

    #[inline]
    pub fn get_broker_put_nums(&self) -> u64 {
        self.current_stats_value(Stats::BROKER_PUT_NUMS, &self.cluster_name)
    }

    #[inline]
    pub fn get_broker_get_nums(&self) -> u64 {
        self.current_stats_value(Stats::BROKER_GET_NUMS, &self.cluster_name)
    }

    #[inline]
    fn current_stats_value(&self, stats_name: &str, stats_key: &str) -> u64 {
        self.stats_table
            .get(stats_name)
            .and_then(|stats| stats.get_stats_item(stats_key))
            .map(|item| item.get_value())
            .unwrap_or(0)
    }

    #[inline]
    pub fn get_stats_item(&self, stats_name: &str, stats_key: &str) -> Option<Arc<StatsItem>> {
        self.stats_table
            .get(stats_name)
            .and_then(|stats_set| stats_set.get_stats_item(stats_key))
    }

    #[inline]
    pub fn record_disk_fall_behind_size(&self, group: &str, topic: &str, queue_id: i32, fall_behind: i64) {
        if let Some(fall_size_set) = &self.moment_stats_item_set_fall_size {
            let item = with_stats_key(
                |key| {
                    let _ = write!(key, "{queue_id}@{topic}@{group}");
                },
                |key| match fall_size_set.get_stats_item_table().get(key) {
                    Some(item) => item.clone(),
                    None => fall_size_set.get_and_create_stats_item(key.to_owned()),
                },
            );
            item.get_value()
                .store(fall_behind, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn inc_topic_put_nums(&self, topic: &str, num: i32, times: i32) {
        if let Some(stats) = &self.hot_sets.topic_put_nums {
            stats.add_value(topic, num, times);
        }
    }

    #[inline]
    pub fn inc_topic_put_size(&self, topic: &str, size: i32) {
        if let Some(stats) = &self.hot_sets.topic_put_size {
            stats.add_value(topic, size, 1);
        }
    }

    #[inline]
    pub fn inc_group_get_nums(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = &self.hot_sets.group_get_nums {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_get_size(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = &self.hot_sets.group_get_size {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_ck_nums(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Self::GROUP_CK_NUMS) {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_ack_nums(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Self::GROUP_ACK_NUMS) {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_get_from_disk_nums(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_FROM_DISK_NUMS) {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_get_from_disk_size(&self, group: &str, topic: &str, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_FROM_DISK_SIZE) {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_broker_get_nums(&self, topic: &str, inc_value: i32) {
        add_kept(
            self.cluster_items.get_nums.as_ref(),
            self.hot_sets.broker_get_nums.as_ref(),
            &self.cluster_name,
            inc_value,
        );
        if !TopicValidator::is_system_topic(topic) {
            add_kept(
                self.cluster_items.get_nums_without_system_topic.as_ref(),
                self.hot_sets.broker_get_nums_without_system_topic.as_ref(),
                &self.cluster_name,
                inc_value,
            );
        }
    }

    #[inline]
    pub fn inc_broker_put_nums(&self, topic: &str, inc_value: i32) {
        add_kept(
            self.cluster_items.put_nums.as_ref(),
            self.hot_sets.broker_put_nums.as_ref(),
            &self.cluster_name,
            inc_value,
        );
        if !TopicValidator::is_system_topic(topic) {
            add_kept(
                self.cluster_items.put_nums_without_system_topic.as_ref(),
                self.hot_sets.broker_put_nums_without_system_topic.as_ref(),
                &self.cluster_name,
                inc_value,
            );
        }
    }

    #[inline]
    pub fn on_topic_deleted(&self, topic: &CheetahString) {
        let topic_str = topic.as_str();

        if let Some(stats) = self.stats_table.get(Stats::TOPIC_PUT_NUMS) {
            stats.del_value(topic_str);
        }
        if let Some(stats) = self.stats_table.get(Stats::TOPIC_PUT_SIZE) {
            stats.del_value(topic_str);
        }

        if self.enable_queue_stat {
            if let Some(stats) = self.stats_table.get(Stats::QUEUE_PUT_NUMS) {
                stats.del_value_by_prefix_key(topic_str, "@");
            }
            if let Some(stats) = self.stats_table.get(Stats::QUEUE_PUT_SIZE) {
                stats.del_value_by_prefix_key(topic_str, "@");
            }
            if let Some(stats) = self.stats_table.get(Stats::QUEUE_GET_NUMS) {
                stats.del_value_by_prefix_key(topic_str, "@");
            }
            if let Some(stats) = self.stats_table.get(Stats::QUEUE_GET_SIZE) {
                stats.del_value_by_prefix_key(topic_str, "@");
            }
        }

        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_NUMS) {
            stats.del_value_by_prefix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_SIZE) {
            stats.del_value_by_prefix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Self::GROUP_ACK_NUMS) {
            stats.del_value_by_prefix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Self::GROUP_CK_NUMS) {
            stats.del_value_by_prefix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::SNDBCK_PUT_NUMS) {
            stats.del_value_by_prefix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_LATENCY) {
            stats.del_value_by_infix_key(topic_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Self::TOPIC_PUT_LATENCY) {
            stats.del_value_by_suffix_key(topic_str, "@");
        }

        if let Some(fall_size) = &self.moment_stats_item_set_fall_size {
            fall_size.del_value_by_infix_key(topic_str, "@");
        }
        if let Some(fall_time) = &self.moment_stats_item_set_fall_time {
            fall_time.del_value_by_infix_key(topic_str, "@");
        }

        info!("Deleted all stats for topic: {}", topic_str);
    }

    #[inline]
    pub fn on_group_deleted(&self, group: &CheetahString) {
        let group_str = group.as_str();

        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_NUMS) {
            stats.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_SIZE) {
            stats.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Self::GROUP_ACK_NUMS) {
            stats.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Self::GROUP_CK_NUMS) {
            stats.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::SNDBCK_PUT_NUMS) {
            stats.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(stats) = self.stats_table.get(Stats::GROUP_GET_LATENCY) {
            stats.del_value_by_suffix_key(group_str, "@");
        }

        if let Some(fall_size) = &self.moment_stats_item_set_fall_size {
            fall_size.del_value_by_suffix_key(group_str, "@");
        }
        if let Some(fall_time) = &self.moment_stats_item_set_fall_time {
            fall_time.del_value_by_suffix_key(group_str, "@");
        }

        info!("Deleted all stats for group: {}", group_str);
    }

    #[inline]
    pub fn inc_queue_put_nums(&self, topic: &str, queue_id: i32, num: i32, times: i32) {
        if self.enable_queue_stat {
            if let Some(stats) = &self.hot_sets.queue_put_nums {
                with_stats_key(
                    |key| {
                        let _ = write!(key, "{topic}@{queue_id}");
                    },
                    |key| stats.add_value(key, num, times),
                );
            }
        }
    }

    #[inline]
    pub fn inc_queue_put_size(&self, topic: &str, queue_id: i32, size: i32) {
        if self.enable_queue_stat {
            if let Some(stats) = &self.hot_sets.queue_put_size {
                with_stats_key(
                    |key| {
                        let _ = write!(key, "{topic}@{queue_id}");
                    },
                    |key| stats.add_value(key, size, 1),
                );
            }
        }
    }

    #[inline]
    pub fn inc_queue_get_nums(&self, topic: &str, queue_id: i32, num: i32, times: i32) {
        if self.enable_queue_stat {
            if let Some(stats) = &self.hot_sets.queue_get_nums {
                with_stats_key(
                    |key| {
                        let _ = write!(key, "{topic}@{queue_id}");
                    },
                    |key| stats.add_value(key, num, times),
                );
            }
        }
    }

    #[inline]
    pub fn inc_queue_get_size(&self, topic: &str, queue_id: i32, size: i32) {
        if self.enable_queue_stat {
            if let Some(stats) = &self.hot_sets.queue_get_size {
                with_stats_key(
                    |key| {
                        let _ = write!(key, "{topic}@{queue_id}");
                    },
                    |key| stats.add_value(key, size, 1),
                );
            }
        }
    }

    #[inline]
    pub fn inc_topic_put_latency(&self, topic: &str, queue_id: i32, inc_value: i32) {
        if let Some(stats) = &self.hot_sets.topic_put_latency {
            with_stats_key(
                |key| {
                    let _ = write!(key, "{queue_id}@{topic}");
                },
                |key| stats.add_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn inc_group_get_latency(&self, group: &str, topic: &str, queue_id: i32, inc_value: i32) {
        if let Some(stats) = &self.hot_sets.group_get_latency {
            with_stats_key(
                |key| {
                    let _ = write!(key, "{queue_id}@{topic}@{group}");
                },
                |key| stats.add_rt_value(key, inc_value, 1),
            );
        }
    }

    #[inline]
    pub fn record_disk_fall_behind_time(&self, group: &str, topic: &str, queue_id: i32, fall_behind: i64) {
        if let Some(fall_time_set) = &self.moment_stats_item_set_fall_time {
            let item = with_stats_key(
                |key| {
                    let _ = write!(key, "{queue_id}@{topic}@{group}");
                },
                |key| match fall_time_set.get_stats_item_table().get(key) {
                    Some(item) => item.clone(),
                    None => fall_time_set.get_and_create_stats_item(key.to_owned()),
                },
            );
            item.get_value()
                .store(fall_behind, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn tps_topic_put_nums(&self, topic: &str) -> f64 {
        match self.stats_table.get(Stats::TOPIC_PUT_NUMS) {
            Some(stats) => stats.get_stats_data_in_minute(topic).get_tps(),
            None => 0.0,
        }
    }

    #[inline]
    pub fn tps_group_get_nums(&self, group: &str, topic: &str) -> f64 {
        let stats_key = build_stats_key(Some(topic), Some(group));
        match self.stats_table.get(Stats::GROUP_GET_NUMS) {
            Some(stats) => stats.get_stats_data_in_minute(&stats_key).get_tps(),
            None => 0.0,
        }
    }

    #[inline]
    pub fn inc_broker_ack_nums(&self, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Self::BROKER_ACK_NUMS) {
            stats.add_value(&self.cluster_name, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_broker_get_from_disk_nums(&self, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Stats::BROKER_GET_FROM_DISK_NUMS) {
            stats.add_value(&self.cluster_name, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_broker_get_from_disk_size(&self, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Stats::BROKER_GET_FROM_DISK_SIZE) {
            stats.add_value(&self.cluster_name, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_send_back_nums(&self, group: &str, topic: &str) {
        if let Some(stats) = self.stats_table.get(Stats::SNDBCK_PUT_NUMS) {
            with_stats_key(
                |key| push_topic_group_key(key, topic, group),
                |key| stats.add_value(key, 1, 1),
            );
        }
    }

    #[inline]
    pub fn inc_dlq_stat_value(&self, key: &str, owner: &str, group: &str, topic: &str, msg_type: &str, inc_value: i32) {
        let stats_key = build_commercial_stats_key(owner, topic, group, msg_type);
        if let Some(stats) = self.stats_table.get(key) {
            stats.add_value(&stats_key, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_commercial_value(
        &self,
        key: &str,
        owner: &str,
        group: &str,
        topic: &str,
        msg_type: &str,
        inc_value: i32,
    ) {
        let stats_key = build_commercial_stats_key(owner, topic, group, msg_type);
        if let Some(stats) = self.stats_table.get(key) {
            stats.add_value(&stats_key, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_account_value(
        &self,
        key: &str,
        account_owner_parent: &str,
        account_owner_self: &str,
        instance_id: &str,
        topic: &str,
        group: &str,
        msg_type: &str,
        inc_value: i32,
    ) {
        let stats_key = build_account_stats_key(
            account_owner_parent,
            account_owner_self,
            instance_id,
            topic,
            group,
            msg_type,
        );
        if let Some(stats) = self.stats_table.get(key) {
            stats.add_value(&stats_key, inc_value, 1);
        }
    }

    #[inline]
    pub fn inc_account_value_with_flow_limit(
        &self,
        key: &str,
        account_owner_parent: &str,
        account_owner_self: &str,
        instance_id: &str,
        topic: &str,
        group: &str,
        msg_type: &str,
        flow_limit_threshold: &str,
        inc_value: i32,
    ) {
        let stats_key = build_account_stats_key_with_flowlimit(
            account_owner_parent,
            account_owner_self,
            instance_id,
            topic,
            group,
            msg_type,
            flow_limit_threshold,
        );
        if let Some(stats) = self.stats_table.get(key) {
            stats.add_value(&stats_key, inc_value, 1);
        }
    }

    pub async fn shutdown(&self) {
        info!("Shutting down BrokerStatsManager...");

        if let Some(sampling) = &self.sampling {
            let report = sampling.shutdown(SCHEDULED_TASK_SHUTDOWN_TIMEOUT).await;
            if report.is_healthy() {
                info!("BrokerStatsManager scheduled tasks stopped");
            } else {
                warn!(
                    report = %report.to_json(),
                    "BrokerStatsManager scheduled task shutdown unhealthy"
                );
            }
        }

        if let Some(fall_size_set) = &self.moment_stats_item_set_fall_size {
            fall_size_set.shutdown().await;
        }
        if let Some(fall_time_set) = &self.moment_stats_item_set_fall_time {
            fall_time_set.shutdown().await;
        }

        self.account_stat_manager.shutdown().await;

        info!("BrokerStatsManager shutdown complete");
    }

    pub fn inc_consumer_register_time(&self, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Self::CONSUMER_REGISTER_TIME) {
            stats.add_value(&self.cluster_name, inc_value, 1);
        }
    }

    pub fn inc_producer_register_time(&self, inc_value: i32) {
        if let Some(stats) = self.stats_table.get(Self::PRODUCER_REGISTER_TIME) {
            stats.add_value(&self.cluster_name, inc_value, 1);
        }
    }

    pub fn inc_channel_idle_num(&self) {
        if let Some(stats) = self.stats_table.get(Self::CHANNEL_ACTIVITY) {
            stats.add_value(Self::CHANNEL_ACTIVITY_IDLE, 1, 1);
        }
    }

    pub fn inc_channel_exception_num(&self) {
        if let Some(stats) = self.stats_table.get(Self::CHANNEL_ACTIVITY) {
            stats.add_value(Self::CHANNEL_ACTIVITY_EXCEPTION, 1, 1);
        }
    }

    pub fn inc_channel_close_num(&self) {
        if let Some(stats) = self.stats_table.get(Self::CHANNEL_ACTIVITY) {
            stats.add_value(Self::CHANNEL_ACTIVITY_CLOSE, 1, 1);
        }
    }

    pub fn inc_channel_connect_num(&self) {
        if let Some(stats) = self.stats_table.get(Self::CHANNEL_ACTIVITY) {
            stats.add_value(Self::CHANNEL_ACTIVITY_CONNECT, 1, 1);
        }
    }
}

#[inline]
pub fn build_stats_key(topic: Option<&str>, group: Option<&str>) -> String {
    let mut str_builder = String::new();
    if let Some(t) = topic {
        str_builder.push_str(t);
    }
    str_builder.push('@');
    if let Some(g) = group {
        str_builder.push_str(g);
    }
    str_builder
}

#[inline]
pub fn create_statistics_kind_meta(
    name: &str,
    item_names: Vec<&str>,
    formatter: &StatisticsItemFormatter,
    interval: u64,
    broker_config: &Arc<StoreRuntimeConfig>,
) -> Arc<StatisticsKindMeta> {
    let printer = StatisticsItemPrinter::new(formatter);
    let scheduled_printer = StatisticsItemScheduledPrinter;
    let kind_meta = StatisticsKindMeta::new(
        name.to_string(),
        item_names.into_iter().map(String::from).collect(),
        scheduled_printer,
    );
    Arc::new(kind_meta)
}

#[inline]
pub fn build_commercial_stats_key(owner: &str, topic: &str, group: &str, type_: &str) -> String {
    format!("{owner}@{topic}@{group}@{type_}")
}

#[inline]
pub fn build_account_stats_key(
    account_owner_parent: &str,
    account_owner_self: &str,
    instance_id: &str,
    topic: &str,
    group: &str,
    msg_type: &str,
) -> String {
    format!("{account_owner_parent}@{account_owner_self}@{instance_id}@{topic}@{group}@{msg_type}")
}

#[inline]
pub fn build_account_stats_key_with_flowlimit(
    account_owner_parent: &str,
    account_owner_self: &str,
    instance_id: &str,
    topic: &str,
    group: &str,
    msg_type: &str,
    flow_limit_threshold: &str,
) -> String {
    format!(
        "{account_owner_parent}@{account_owner_self}@{instance_id}@{topic}@{group}@{msg_type}@{flow_limit_threshold}"
    )
}

#[inline]
pub fn build_account_stat_key(owner: &str, instance_id: &str, topic: &str, group: &str, msg_type: &str) -> String {
    format!("{owner}|{instance_id}|{topic}|{group}|{msg_type}")
}

#[inline]
pub fn build_account_stat_key_with_flowlimit(
    owner: &str,
    instance_id: &str,
    topic: &str,
    group: &str,
    msg_type: &str,
    flow_limit_threshold: &str,
) -> String {
    format!("{owner}|{instance_id}|{topic}|{group}|{msg_type}|{flow_limit_threshold}")
}

#[inline]
pub fn split_account_stat_key(account_stat_key: &str) -> Vec<&str> {
    account_stat_key.split('|').collect()
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;

    use rocketmq_runtime::RuntimeOwner;

    use super::*;

    fn test_task_group(name: &'static str) -> TaskGroup {
        static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
        OWNER
            .get_or_init(|| RuntimeOwner::new().expect("test runtime owner should start"))
            .root_context()
            .component(name)
            .task_group()
            .clone()
    }

    #[test]
    fn build_commercial_stats_key_creates_correct_key() {
        let key = build_commercial_stats_key("owner1", "topic1", "group1", "type1");
        assert_eq!(key, "owner1@topic1@group1@type1");
    }

    #[test]
    fn build_account_stats_key_creates_correct_key() {
        let key = build_account_stats_key("parent1", "self1", "id1", "topic1", "group1", "type1");
        assert_eq!(key, "parent1@self1@id1@topic1@group1@type1");
    }

    #[test]
    fn build_account_stats_key_with_flowlimit_creates_correct_key() {
        let key =
            build_account_stats_key_with_flowlimit("parent1", "self1", "id1", "topic1", "group1", "type1", "limit1");
        assert_eq!(key, "parent1@self1@id1@topic1@group1@type1@limit1");
    }

    #[test]
    fn build_account_stat_key_creates_correct_key() {
        let key = build_account_stat_key("owner1", "id1", "topic1", "group1", "type1");
        assert_eq!(key, "owner1|id1|topic1|group1|type1");
    }

    #[test]
    fn build_account_stat_key_with_flowlimit_creates_correct_key() {
        let key = build_account_stat_key_with_flowlimit("owner1", "id1", "topic1", "group1", "type1", "limit1");
        assert_eq!(key, "owner1|id1|topic1|group1|type1|limit1");
    }

    #[test]
    fn max_stats_idle_time_follows_the_java_broker_rules() {
        // A negative value disables eviction, values from 0 to 10 are raised to 30, and larger
        // values are used as is.
        for (configured, effective) in [
            (-1, None),
            (-30, None),
            (0, Some(30)),
            (10, Some(30)),
            (11, Some(11)),
            (120, Some(120)),
        ] {
            assert_eq!(
                BrokerStatsManager::effective_max_stats_idle_minutes(configured),
                effective,
                "maxStatsIdleTimeInMinutes={configured}"
            );
        }
    }

    /// Waits until the millisecond clock moves past `after_ms`, so items updated next have a
    /// later timestamp than items updated before.
    fn tick_past(after_ms: u64) {
        while current_millis() <= after_ms {
            std::thread::yield_now();
        }
    }

    const MINUTE_MS: u64 = 60 * 1000;

    #[test]
    fn clean_all_resource_evicts_only_stale_items_of_the_cleaned_sets() {
        // Two sets that are not cleaned: the queue-level put count and the Broker-wide put count.
        let excluded = [Stats::QUEUE_PUT_NUMS, Stats::BROKER_PUT_NUMS];
        let stats_table = DashMap::new();
        for stats_name in BrokerStatsManager::NEED_CLEAN_STATS_SET.iter().chain(&excluded) {
            let set = StatsItemSet::new(stats_name.to_string());
            set.add_value("Stale", 1, 1);
            stats_table.insert(stats_name.to_string(), set);
        }
        let stale_ms = stats_table
            .get(Stats::TOPIC_PUT_NUMS)
            .and_then(|set| set.get_stats_item("Stale"))
            .map(|item| item.get_last_update_timestamp())
            .expect("stale item");
        tick_past(
            stats_table
                .iter()
                .filter_map(|set| set.get_stats_item("Stale"))
                .map(|item| item.get_last_update_timestamp())
                .max()
                .unwrap_or(stale_ms),
        );
        for set in stats_table.iter() {
            set.add_value("Fresh", 1, 1);
        }
        let fresh_ms = stats_table
            .iter()
            .filter_map(|set| set.get_stats_item("Fresh"))
            .map(|item| item.get_last_update_timestamp())
            .min()
            .expect("fresh items");
        // At this time the fresh items have been idle exactly 30 minutes, which is kept, and the
        // stale items longer.
        let sweep_ms = fresh_ms + 30 * MINUTE_MS;
        let keys = |stats_name: &str| {
            let set = stats_table.get(stats_name).expect("stats set");
            ["Stale", "Fresh"].map(|key| set.get_stats_item(key).is_some())
        };

        // A negative limit disables eviction.
        BrokerStatsManager::clean_all_resource(&stats_table, -1, sweep_ms);
        for stats_name in BrokerStatsManager::NEED_CLEAN_STATS_SET {
            assert_eq!([true, true], keys(stats_name), "{stats_name} with eviction disabled");
        }

        // 0 is raised to 30 minutes.
        BrokerStatsManager::clean_all_resource(&stats_table, 0, sweep_ms);
        for stats_name in BrokerStatsManager::NEED_CLEAN_STATS_SET {
            assert_eq!([false, true], keys(stats_name), "{stats_name}");
        }
        for stats_name in excluded {
            assert_eq!([true, true], keys(stats_name), "{stats_name} is not cleaned");
        }
    }

    fn evicting_manager() -> BrokerStatsManager {
        static OWNER: OnceLock<RuntimeOwner> = OnceLock::new();
        let task_group = OWNER
            .get_or_init(|| RuntimeOwner::new().expect("test runtime owner should start"))
            .root_context()
            .component("broker-stats-idle-eviction-test")
            .task_group()
            .clone();
        let config = StoreRuntimeConfig {
            max_stats_idle_time_in_minutes: 30,
            ..StoreRuntimeConfig::default()
        };
        BrokerStatsManager::new(Arc::new(config), task_group)
    }

    fn put_totals(manager: &BrokerStatsManager, topic: &str) -> [Option<(u64, u64)>; 2] {
        [Stats::TOPIC_PUT_NUMS, Stats::TOPIC_PUT_SIZE].map(|stats_name| {
            manager
                .get_stats_item(stats_name, topic)
                .map(|item| (item.get_value(), item.get_times()))
        })
    }

    #[tokio::test]
    async fn first_put_after_an_idle_eviction_is_reported() {
        let manager = evicting_manager();
        manager.record_put_success("TopicA", 0, 1, 10, 1);
        manager.record_put_success("TopicA", 0, 1, 10, 1);
        assert_eq!([Some((2, 2)), Some((20, 2))], put_totals(&manager, "TopicA"));

        let last_put_ms = manager
            .get_stats_item(Stats::TOPIC_PUT_NUMS, "TopicA")
            .map(|item| item.get_last_update_timestamp())
            .expect("put item");
        BrokerStatsManager::clean_all_resource(&manager.stats_table, 30, last_put_ms + 31 * MINUTE_MS);
        assert_eq!([None, None], put_totals(&manager, "TopicA"), "idle topic evicted");

        manager.record_put_success("TopicA", 0, 1, 10, 1);
        assert_eq!([Some((1, 1)), Some((10, 1))], put_totals(&manager, "TopicA"));
    }

    #[test]
    fn puts_racing_an_idle_eviction_are_never_lost() {
        // Each round, one thread puts while another evicts everything the put has not refreshed:
        // the put has to end up either in the kept item or in a new one, never in an evicted
        // item that is no longer reported.
        let manager = Arc::new(evicting_manager());
        for round in 0..200 {
            let topic = format!("Topic{round}");
            manager.record_put_success(&topic, 0, 2, 20, 1);
            let idle_ms = manager
                .get_stats_item(Stats::TOPIC_PUT_NUMS, &topic)
                .map(|item| item.get_last_update_timestamp())
                .expect("put item");
            tick_past(idle_ms);
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let put = {
                let (manager, barrier, topic) = (Arc::clone(&manager), Arc::clone(&barrier), topic.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    manager.record_put_success(&topic, 0, 1, 10, 1);
                })
            };
            barrier.wait();
            // A zero idle limit just after the first put: only an item the racing put has
            // refreshed survives. `effective_max_stats_idle_minutes` never maps to zero, so the
            // set is swept directly.
            for stats_name in [Stats::TOPIC_PUT_NUMS, Stats::TOPIC_PUT_SIZE] {
                manager
                    .stats_table
                    .get(stats_name)
                    .expect("stats set")
                    .clean_resource_at(idle_ms + 1, 0);
            }
            put.join().expect("put thread");

            let [nums, size] = put_totals(&manager, &topic);
            assert!(matches!(nums, Some((3, 2)) | Some((1, 1))), "round {round}: {nums:?}");
            assert!(matches!(size, Some((30, 2)) | Some((10, 1))), "round {round}: {size:?}");
        }
    }

    #[test]
    fn split_account_stat_key_splits_correctly() {
        let parts = split_account_stat_key("part1|part2|part3|part4|part5");
        assert_eq!(parts, vec!["part1", "part2", "part3", "part4", "part5"]);
    }

    #[tokio::test]
    async fn test_broker_stats_manager_initialization() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        assert_eq!(manager.get_cluster_name(), "DefaultCluster");
        assert!(!manager.get_stats_table().is_empty());
    }

    #[tokio::test]
    async fn sampling_helpers_populate_java_compatible_stats_windows() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_topic_put_nums("TestTopic", 100, 1);
        manager.inc_group_get_nums("TestGroup", "TestTopic", 40);

        BrokerStatsManager::sample_stats_table_in_seconds(&manager.stats_table);
        BrokerStatsManager::sample_stats_table_in_minutes(&manager.stats_table);
        BrokerStatsManager::sample_stats_table_in_hours(&manager.stats_table);

        let stats = manager
            .stats_table
            .get(Stats::TOPIC_PUT_NUMS)
            .expect("topic stats should exist");
        let item = stats
            .get_stats_item("TestTopic")
            .expect("topic stats item should exist");

        assert_eq!(stats.get_stats_data_in_minute("TestTopic").get_sum(), 100);
        assert_eq!(stats.get_stats_data_in_hour("TestTopic").get_sum(), 100);
        assert_eq!(item.get_stats_data_in_day().get_sum(), 100);

        let group_stats_key = build_stats_key(Some("TestTopic"), Some("TestGroup"));
        let group_stats = manager
            .stats_table
            .get(Stats::GROUP_GET_NUMS)
            .expect("group get stats should exist");
        let group_item = group_stats
            .get_stats_item(&group_stats_key)
            .expect("group get stats item should exist");

        assert_eq!(group_stats.get_stats_data_in_minute(&group_stats_key).get_sum(), 40);
        assert_eq!(group_stats.get_stats_data_in_hour(&group_stats_key).get_sum(), 40);
        assert_eq!(group_item.get_stats_data_in_day().get_sum(), 40);
    }

    /// Admin commands and the Dashboard read these exact key strings, so building them in a
    /// reused buffer must not change them.
    #[tokio::test]
    async fn per_message_stats_keep_their_composite_keys() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_queue_put_nums("TopicA", 3, 2, 1);
        manager.inc_queue_put_size("TopicA", 3, 64);
        manager.inc_topic_put_latency("TopicA", 3, 5);
        manager.inc_group_get_nums("GroupA", "TopicA", 4);
        manager.inc_group_get_latency("GroupA", "TopicA", 3, 7);
        manager.record_disk_fall_behind_time("GroupA", "TopicA", 3, 900);
        manager.record_disk_fall_behind_size("GroupA", "TopicA", 3, 1_024);

        let value = |name: &str, key: &str| manager.get_stats_item(name, key).map(|item| item.get_value());
        assert_eq!(value(Stats::QUEUE_PUT_NUMS, "TopicA@3"), Some(2));
        assert_eq!(value(Stats::QUEUE_PUT_SIZE, "TopicA@3"), Some(64));
        assert_eq!(value(BrokerStatsManager::TOPIC_PUT_LATENCY, "3@TopicA"), Some(5));
        assert_eq!(value(Stats::GROUP_GET_NUMS, "TopicA@GroupA"), Some(4));
        assert_eq!(value(Stats::GROUP_GET_LATENCY, "3@TopicA@GroupA"), Some(7));

        let moment = |set: &Option<Arc<MomentStatsItemSet>>| {
            set.as_ref()
                .and_then(|set| {
                    set.get_stats_item_table()
                        .get("3@TopicA@GroupA")
                        .map(|item| item.clone())
                })
                .map(|item| item.get_value().load(std::sync::atomic::Ordering::Relaxed))
        };
        assert_eq!(moment(&manager.moment_stats_item_set_fall_time), Some(900));
        assert_eq!(moment(&manager.moment_stats_item_set_fall_size), Some(1_024));
    }

    #[tokio::test]
    async fn test_inc_topic_put_nums() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_topic_put_nums("TestTopic", 100, 1);
        manager.inc_topic_put_nums("TestTopic", 200, 1);

        if let Some(stats) = manager.stats_table.get(Stats::TOPIC_PUT_NUMS) {
            if let Some(item) = stats.get_stats_item("TestTopic") {
                assert_eq!(item.get_value(), 300);
            } else {
                panic!("TestTopic stats item not found");
            }
        } else {
            panic!("TOPIC_PUT_NUMS stats not found");
        };
    }

    #[tokio::test]
    async fn test_inc_group_get_nums() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_group_get_nums("TestGroup", "TestTopic", 50);
        manager.inc_group_get_nums("TestGroup", "TestTopic", 30);

        let stats_key = build_stats_key(Some("TestTopic"), Some("TestGroup"));
        if let Some(stats) = manager.stats_table.get(Stats::GROUP_GET_NUMS) {
            if let Some(item) = stats.get_stats_item(&stats_key) {
                assert_eq!(item.get_value(), 80);
            } else {
                panic!("Stats item not found");
            }
        } else {
            panic!("GROUP_GET_NUMS stats not found");
        };
    }

    #[tokio::test]
    async fn test_inc_broker_put_nums_excludes_system_topic() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_broker_put_nums("UserTopic", 100);
        manager.inc_broker_put_nums("SCHEDULE_TOPIC_XXXX", 50);

        if let Some(stats) = manager
            .stats_table
            .get(BrokerStatsManager::BROKER_PUT_NUMS_WITHOUT_SYSTEM_TOPIC)
        {
            if let Some(item) = stats.get_stats_item(&manager.cluster_name) {
                assert_eq!(item.get_value(), 100);
            }
        };
    }

    #[tokio::test]
    async fn broker_num_getters_return_current_totals_before_sampling() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_broker_put_nums("UserTopic", 500);
        manager.inc_broker_put_nums("SCHEDULE_TOPIC_XXXX", 50);
        manager.inc_broker_get_nums("UserTopic", 300);
        manager.inc_broker_get_nums("SCHEDULE_TOPIC_XXXX", 70);

        assert_eq!(manager.get_broker_put_nums(), 550);
        assert_eq!(manager.get_broker_get_nums(), 370);
        assert_eq!(manager.get_broker_puts_num_without_system_topic(), 500);
        assert_eq!(manager.get_broker_gets_num_without_system_topic(), 300);
    }

    #[tokio::test]
    async fn test_inc_send_back_nums() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_send_back_nums("TestGroup", "TestTopic");
        manager.inc_send_back_nums("TestGroup", "TestTopic");

        let stats_key = build_stats_key(Some("TestTopic"), Some("TestGroup"));
        if let Some(stats) = manager.stats_table.get(Stats::SNDBCK_PUT_NUMS) {
            if let Some(item) = stats.get_stats_item(&stats_key) {
                assert_eq!(item.get_value(), 2);
            }
        };
    }

    #[tokio::test]
    async fn test_inc_commercial_value() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_commercial_value(
            BrokerStatsManager::COMMERCIAL_MSG_NUM,
            "owner1",
            "group1",
            "topic1",
            "SEND",
            1000,
        );

        let stats_key = build_commercial_stats_key("owner1", "topic1", "group1", "SEND");
        if let Some(stats) = manager.stats_table.get(BrokerStatsManager::COMMERCIAL_MSG_NUM) {
            let snapshot = stats.get_stats_data_in_minute(&stats_key);
            assert_eq!(snapshot.get_sum(), 1000);
        };
    }

    #[tokio::test]
    async fn test_inc_disk_stats() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_group_get_from_disk_nums("TestGroup", "TestTopic", 10);
        manager.inc_group_get_from_disk_size("TestGroup", "TestTopic", 1024);

        let stats_key = build_stats_key(Some("TestTopic"), Some("TestGroup"));

        if let Some(stats) = manager.stats_table.get(Stats::GROUP_GET_FROM_DISK_NUMS) {
            if let Some(item) = stats.get_stats_item(&stats_key) {
                assert_eq!(item.get_value(), 10);
            }
        }

        if let Some(stats) = manager.stats_table.get(Stats::GROUP_GET_FROM_DISK_SIZE) {
            if let Some(item) = stats.get_stats_item(&stats_key) {
                assert_eq!(item.get_value(), 1024);
            }
        };
    }

    #[tokio::test]
    async fn test_query_interfaces() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_broker_put_nums("UserTopic", 500);
        manager.inc_broker_get_nums("UserTopic", 300);

        if let Some(stats) = manager.stats_table.get(Stats::BROKER_PUT_NUMS) {
            if let Some(item) = stats.get_stats_item(&manager.cluster_name) {
                assert_eq!(item.get_value(), 500);
            }
        }

        if let Some(stats) = manager.stats_table.get(Stats::BROKER_GET_NUMS) {
            if let Some(item) = stats.get_stats_item(&manager.cluster_name) {
                assert_eq!(item.get_value(), 300);
            }
        };
    }

    #[tokio::test]
    async fn test_get_stats_item() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_topic_put_nums("TestTopic", 100, 1);

        let item = manager.get_stats_item(Stats::TOPIC_PUT_NUMS, "TestTopic");
        assert!(item.is_some());

        let item = manager.get_stats_item(Stats::TOPIC_PUT_NUMS, "NonExistentTopic");
        assert!(item.is_none());
    }

    #[tokio::test]
    async fn test_inc_producer_consumer_register_time() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_producer_register_time(100);
        manager.inc_consumer_register_time(200);

        if let Some(stats) = manager.stats_table.get(BrokerStatsManager::PRODUCER_REGISTER_TIME) {
            if let Some(item) = stats.get_stats_item(&manager.cluster_name) {
                assert_eq!(item.get_value(), 100);
            }
        }

        if let Some(stats) = manager.stats_table.get(BrokerStatsManager::CONSUMER_REGISTER_TIME) {
            if let Some(item) = stats.get_stats_item(&manager.cluster_name) {
                assert_eq!(item.get_value(), 200);
            }
        };
    }
    #[tokio::test]
    async fn test_concurrent_increments() {
        use std::thread;

        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = Arc::new(BrokerStatsManager::new(
            broker_config,
            test_task_group("broker-stats-manager-test"),
        ));

        let mut handles = vec![];

        for _i in 0..10 {
            let manager_clone = Arc::clone(&manager);
            let handle = thread::spawn(move || {
                for _ in 0..100 {
                    manager_clone.inc_topic_put_nums("ConcurrentTopic", 1, 1);
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.join().unwrap();
        }

        if let Some(stats) = manager.stats_table.get(Stats::TOPIC_PUT_NUMS) {
            if let Some(item) = stats.get_stats_item("ConcurrentTopic") {
                assert_eq!(item.get_value(), 1000);
            }
        };
    }

    #[tokio::test]
    async fn test_concurrent_different_topics() {
        use std::thread;

        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = Arc::new(BrokerStatsManager::new(
            broker_config,
            test_task_group("broker-stats-manager-test"),
        ));

        let mut handles = vec![];

        for i in 0..5 {
            let manager_clone = Arc::clone(&manager);
            let topic = format!("Topic{}", i);
            let handle = thread::spawn(move || {
                for _ in 0..50 {
                    manager_clone.inc_topic_put_nums(&topic, 2, 1);
                }
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.join().unwrap();
        }

        for i in 0..5 {
            let topic = format!("Topic{}", i);
            if let Some(stats) = manager.stats_table.get(Stats::TOPIC_PUT_NUMS) {
                if let Some(item) = stats.get_stats_item(&topic) {
                    assert_eq!(item.get_value(), 100);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_start_with_sampling() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager =
            BrokerStatsManager::new_with_sampling(broker_config, test_task_group("broker-stats-manager-test"));

        manager.start();

        let sampling = manager.sampling.as_ref().expect("sampling is enabled");
        assert_eq!(sampling.snapshot().len(), 4);
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_shutdown_cancels_tasks() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager =
            BrokerStatsManager::new_with_sampling(broker_config, test_task_group("broker-stats-manager-test"));

        manager.start();
        let sampling = manager.sampling.as_ref().expect("sampling is enabled");
        assert_eq!(sampling.group().task_count(), 4, "one driver per schedule");

        manager.shutdown().await;
        assert_eq!(sampling.group().task_count(), 0);
    }

    #[tokio::test]
    async fn test_on_topic_deleted() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_topic_put_nums("DeletedTopic", 100, 1);
        manager.inc_topic_put_size("DeletedTopic", 1024);
        manager.inc_group_get_nums("TestGroup", "DeletedTopic", 50);

        assert!(manager.get_stats_item(Stats::TOPIC_PUT_NUMS, "DeletedTopic").is_some());

        manager.on_topic_deleted(&CheetahString::from("DeletedTopic"));

        assert!(manager.get_stats_item(Stats::TOPIC_PUT_NUMS, "DeletedTopic").is_none());
    }

    #[tokio::test]
    async fn test_on_group_deleted() {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let manager = BrokerStatsManager::new(broker_config, test_task_group("broker-stats-manager-test"));

        manager.inc_group_get_nums("DeletedGroup", "TestTopic", 50);
        manager.inc_group_get_size("DeletedGroup", "TestTopic", 1024);

        let stats_key = build_stats_key(Some("TestTopic"), Some("DeletedGroup"));
        assert!(manager.get_stats_item(Stats::GROUP_GET_NUMS, &stats_key).is_some());

        manager.on_group_deleted(&CheetahString::from("DeletedGroup"));

        assert!(manager.get_stats_item(Stats::GROUP_GET_NUMS, &stats_key).is_none());
    }
}
