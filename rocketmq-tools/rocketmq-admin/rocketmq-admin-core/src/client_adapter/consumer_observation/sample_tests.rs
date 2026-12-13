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

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::pending;

#[path = "sample_wire.rs"]
mod wire;

use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::route_data_view::{BrokerData, QueueData};
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use tokio::sync::Notify;

use super::*;

struct Mock {
    pins: DoctorRequest,
    info: ClusterInfo,
    retry: TopicRouteData,
    topic: TopicRouteData,
    stats: RefCell<BTreeMap<String, Read<ConsumeStats>>>,
    commit: Read<i64>,
    maximum: Read<i64>,
    calls: RefCell<Vec<u16>>,
    interrupt: Option<usize>,
    cancel: Notify,
}

fn topology(count: usize, port: u16) -> BTreeMap<String, String> {
    (0..count)
        .map(|i| (format!("b{i:02}"), format!("private-{i}:{port}")))
        .collect()
}

fn stats(broker: &str, count: i32, maximum: i64, commit: i64) -> ConsumeStats {
    let mut stats = ConsumeStats::new();
    for id in 0..count {
        let mut offsets = OffsetWrapper::new();
        offsets.set_broker_offset(maximum);
        offsets.set_consumer_offset(commit);
        offsets.set_pull_offset(commit);
        stats
            .offset_table
            .insert(MessageQueue::from_parts("Orders", broker, id), offsets);
    }
    stats
}

impl Mock {
    fn new(brokers: usize, queues: i32) -> Self {
        Self::on_port(brokers, queues, 10911)
    }

    fn on_port(brokers: usize, queues: i32, port: u16) -> Self {
        let map = topology(brokers, port);
        let mut topic = TopicRouteData::default();
        let mut replies = BTreeMap::new();
        for (name, endpoint) in &map {
            let broker = BrokerData::new(
                "east".into(),
                name.as_str().into(),
                HashMap::from([(0, endpoint.as_str().into())]),
                None,
            );
            topic.broker_datas.push(broker);
            topic
                .queue_datas
                .push(QueueData::new(name.as_str().into(), queues as u32, 1, 6, 0));
            replies.insert(endpoint.clone(), Ok(stats(name, queues, 10, 7)));
        }
        let info = ClusterInfo::new(
            Some(
                topic
                    .broker_datas
                    .iter()
                    .map(|b| (b.broker_name().clone(), b.clone()))
                    .collect(),
            ),
            Some(HashMap::from([(
                "east".into(),
                map.keys().map(|s| s.as_str().into()).collect(),
            )])),
        );
        Self {
            pins: DoctorRequest::try_new("ns:9876".into(), "east".into(), "probe".into(), map).unwrap(),
            info,
            retry: topic.clone(),
            topic,
            stats: RefCell::new(replies),
            commit: Ok(0),
            maximum: Ok(0),
            calls: RefCell::default(),
            interrupt: None,
            cancel: Notify::new(),
        }
    }

    fn set(&self, broker: usize, result: Read<ConsumeStats>) {
        self.stats
            .borrow_mut()
            .insert(format!("private-{broker}:10911"), result);
    }

    async fn call(&self, code: u16) {
        self.calls.borrow_mut().push(code);
        if self.interrupt == Some(self.calls.borrow().len()) {
            self.cancel.notify_one();
            pending::<()>().await;
        }
    }

    async fn sample(&self) -> QueueSample {
        let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10_000).unwrap();
        run(self, &self.pins, &request, 1234, self.cancel.notified()).await
    }
}

impl Source for Mock {
    async fn cluster(&self, endpoint: &str) -> Read<ClusterInfo> {
        assert_eq!(endpoint, "ns:9876");
        self.call(106).await;
        Ok(self.info.clone())
    }

    async fn route(&self, endpoint: &str, topic: &str) -> Read<TopicRouteData> {
        assert_eq!(endpoint, "ns:9876");
        self.call(105).await;
        Ok(match topic {
            "%RETRY%billing" => self.retry.clone(),
            "Orders" => self.topic.clone(),
            _ => panic!("unexpected topic"),
        })
    }

    async fn stats(&self, endpoint: &str, group: &str, topic: &str, remaining: &mut usize) -> Read<ConsumeStats> {
        assert_eq!((group, topic), ("billing", "Orders"));
        self.call(208).await;
        let stats = self.stats.borrow_mut().remove(endpoint).unwrap()?;
        if stats.offset_table.len() > *remaining {
            *remaining = 0;
            return Err(Failure::RowLimit);
        }
        *remaining -= stats.offset_table.len();
        Ok(stats)
    }

    async fn commit(&self, endpoint: &str, group: &str, queue: &MessageQueue) -> Read<i64> {
        assert_eq!(endpoint, self.pins.pins()[queue.broker_name().as_str()]);
        assert_eq!((group, queue.topic_str()), ("billing", "Orders"));
        self.call(14).await;
        self.commit
    }

    async fn maximum(&self, endpoint: &str, queue: &MessageQueue) -> Read<i64> {
        assert_eq!(endpoint, self.pins.pins()[queue.broker_name().as_str()]);
        self.call(30).await;
        self.maximum
    }
}

#[tokio::test]
async fn bounded_masters_and_stage_counts_are_independent_of_failures() {
    assert!(DoctorRequest::try_new("ns:9876".into(), "east".into(), "probe".into(), topology(65, 10911)).is_err());
    for failures in [0, 17, 64] {
        let mock = Mock::new(64, 1);
        for i in 0..failures {
            mock.set(i, Err(Failure::Denied));
        }
        let report = mock.sample().await;
        assert_eq!(
            report.total_reads(),
            SampleReads {
                attempted: 67,
                succeeded: 67 - failures
            }
        );
        assert_eq!(
            report.reads_at(Stage::Statistics),
            SampleReads {
                attempted: 64,
                succeeded: 64 - failures
            }
        );
        assert_eq!(report.expected_sources(), Some(64));
        assert_eq!(report.observed_sources(), 64 - failures);
        assert_eq!(report.failure_count, failures);
        assert_eq!(report.failures.len(), failures.min(16));
        assert_eq!(report.expected_queues(), Some(64));
        assert_eq!(report.missing_queues(), Some(failures as u64));
        assert_eq!(report.observed_at_millis, 1234);
        assert_eq!(report.source_skew.is_some(), failures < 64);
        assert!(report.source_skew.is_none_or(|skew| skew <= report.elapsed));
        assert!(!format!("{report:?}").contains("private-"));
        assert_eq!(
            report.state,
            match failures {
                0 => SampleState::Complete,
                64 => SampleState::Failed,
                _ => SampleState::Partial,
            }
        );
    }
}

#[tokio::test]
async fn rows_are_measured_before_retention_and_decode_limits_are_independent() {
    for count in [10_000, 10_001] {
        let report = Mock::new(1, count).sample().await;
        assert_eq!(report.queues.len(), 10_000);
        assert_eq!(report.observed_queues(), count as usize);
        assert_eq!(report.missing_queues(), Some(0));
        assert_eq!(report.truncated, count > 10_000);
        assert_eq!(report.queues[9999].queue_id, 9999);
        assert_eq!(
            report.state,
            if count > 10_000 {
                SampleState::Partial
            } else {
                SampleState::Complete
            }
        );
    }
    let report = Mock::new(6, 10_000).sample().await;
    assert_eq!(report.reads_at(Stage::Statistics).attempted, 5);
    assert_eq!(report.observed_queues(), 50_000);
    assert_eq!(report.missing_queues(), Some(10_000));
    assert_eq!(report.failures[0].kind, Failure::RowLimit);
    assert!(report.truncated);
}

#[tokio::test]
async fn business_scope_survives_an_incomplete_retry_route_and_sparse_reply() {
    let mut mock = Mock::new(2, 2);
    mock.retry.broker_datas.pop();
    mock.retry.queue_datas.pop();
    mock.set(0, Ok(stats("b00", 1, 9, 7)));
    let report = mock.sample().await;
    assert_eq!(*mock.calls.borrow(), [106, 105, 105, 208]);
    assert_eq!(report.brokers["b01"].source, StatsSource::OutsideRetryRoute);
    assert_eq!(report.expected_queues(), Some(4));
    assert_eq!(report.observed_queues(), 1);
    assert_eq!(report.missing_queues(), Some(3));
    assert_eq!(report.queues[0].lag(), Some(2));
    assert_eq!(report.queues[0].inflight, None);
    assert_eq!(report.state, SampleState::Partial);

    let mock = Mock::new(1, 2);
    mock.set(0, Ok(ConsumeStats::new()));
    let report = mock.sample().await;
    assert_eq!(report.state, SampleState::Empty);
    assert_eq!(report.reads_at(Stage::Statistics).succeeded, 1);
    assert_eq!(report.missing_queues(), Some(2));
}

#[tokio::test]
async fn same_logical_name_with_another_master_changes_the_route() {
    let a = Mock::new(1, 1).sample().await;
    assert_eq!(a.route, Mock::new(1, 1).sample().await.route);
    assert_ne!(a.route, Mock::on_port(1, 1, 10912).sample().await.route);
    assert_ne!(a.route, Mock::new(1, 2).sample().await.route);
}

#[tokio::test]
async fn no_stats_on_duplicate_missing_unpinned_or_static_identity() {
    for case in 0..8 {
        let mut mock = Mock::new(2, 1);
        match case {
            0 => {
                mock.topic.broker_datas[0]
                    .broker_addrs_mut()
                    .insert(0, "foreign:10911".into());
            }
            1 => mock.retry.queue_datas.push(mock.retry.queue_datas[0].clone()),
            2 => mock.topic.broker_datas.push(mock.topic.broker_datas[0].clone()),
            3 => {
                mock.topic.queue_datas.pop();
            }
            4 => {
                mock.retry.broker_datas[0].broker_addrs_mut().remove(&0);
            }
            5 => {
                mock.info
                    .broker_addr_table
                    .as_mut()
                    .unwrap()
                    .get_mut("b00")
                    .unwrap()
                    .broker_addrs_mut()
                    .insert(0, "foreign:10911".into());
            }
            6 => {
                mock.topic.topic_queue_mapping_by_broker = Some(HashMap::from([("b00".into(), Default::default())]));
            }
            _ => {
                mock.topic.queue_datas[0].read_queue_nums = u32::MAX;
            }
        }
        let report = mock.sample().await;
        assert_eq!(report.state, SampleState::Failed);
        assert_eq!(report.route, None);
        assert_eq!(report.reads_at(Stage::Statistics).attempted, 0);
        if case == 5 {
            assert_eq!(report.total_reads().attempted, 1);
        }
    }
}

#[tokio::test]
async fn wrong_rows_are_rejected_without_offset_probes() {
    let mut foreign_topic = ConsumeStats::new();
    foreign_topic
        .offset_table
        .insert(MessageQueue::from_parts("Other", "b00", 0), OffsetWrapper::default());
    for stats in [foreign_topic, stats("foreign", 1, 0, 0), stats("b00", 2, 0, 0)] {
        let mock = Mock::new(1, 1);
        mock.set(0, Ok(stats));
        let report = mock.sample().await;
        assert_eq!(report.state, SampleState::Failed);
        assert!(report.queues.is_empty());
        assert_eq!(report.total_reads().succeeded, 4);
        assert_eq!(report.failures[0].kind, Failure::Mismatch);
    }
}

#[tokio::test]
async fn only_confirmed_zero_is_measured_and_absence_requires_code_22() {
    for (commit, expected) in [
        (Ok(0), CommitEvidence::Recorded(0)),
        (Ok(4), CommitEvidence::Unknown),
        (Ok(-1), CommitEvidence::Unknown),
        (Err(Failure::Uncommitted), CommitEvidence::Uncommitted),
        (Err(Failure::Timeout), CommitEvidence::Unknown),
        (Err(Failure::Unsupported), CommitEvidence::Unknown),
        (Err(Failure::Denied), CommitEvidence::Unknown),
    ] {
        let mut mock = Mock::new(1, 1);
        mock.set(0, Ok(stats("b00", 1, 0, 0)));
        mock.commit = commit;
        let report = mock.sample().await;
        assert_eq!(*mock.calls.borrow(), [106, 105, 105, 208, 14, 30]);
        let row = &report.queues[0];
        assert_eq!(row.commit, expected);
        assert_eq!(row.broker_offset, Some(0));
        assert_eq!(row.lag(), (commit == Ok(0)).then_some(0));
        assert_eq!(row.inflight, None);
        assert_eq!(report.reads_at(Stage::Commit).succeeded, usize::from(commit.is_ok()));
        assert_eq!(report.state == SampleState::Complete, commit == Ok(0));
    }
    for maximum in [Ok(2), Ok(-1), Err(Failure::Timeout)] {
        let mut mock = Mock::new(1, 1);
        mock.maximum = maximum;
        mock.set(0, Ok(stats("b00", 1, 0, 0)));
        let report = mock.sample().await;
        assert_eq!(report.queues[0].broker_offset, None);
        assert_eq!(report.queues[0].lag(), None);
    }
}

#[tokio::test]
async fn cancellation_does_not_credit_pending_or_unverified_zeros() {
    for interrupted in [5, 7] {
        let mut mock = Mock::new(3, 1);
        mock.set(0, Ok(stats("b00", 1, 0, 0)));
        mock.interrupt = Some(interrupted);
        let report = mock.sample().await;
        assert_eq!(report.state, SampleState::Cancelled);
        assert_eq!(
            report.total_reads(),
            SampleReads {
                attempted: interrupted,
                succeeded: interrupted - 1
            }
        );
        assert_eq!(mock.calls.borrow().len(), interrupted);
        assert_eq!(report.queues[0].commit, CommitEvidence::Unknown);
        assert_eq!(report.queues[0].broker_offset, None);
        assert_eq!(report.queues[0].lag(), None);
        if interrupted == 5 {
            assert_eq!(report.brokers["b02"].source, StatsSource::NotChecked);
        }
    }
    let mock = Mock::new(1, 1);
    mock.cancel.notify_one();
    assert_eq!(mock.sample().await.total_reads().attempted, 0);
}

#[tokio::test]
async fn zero_verification_budget_is_hard_and_keeps_unchecked_rows_unknown() {
    let mock = Mock::new(1, 65);
    mock.set(0, Ok(stats("b00", 65, 0, 0)));
    let report = mock.sample().await;
    assert_eq!(report.total_reads().attempted, 4 + MAX_QUEUE_VERIFICATIONS);
    assert_eq!(report.failure_count, 2);
    assert_eq!(report.queues[63].lag(), Some(0));
    assert_eq!(report.queues[64].lag(), None);
    assert_eq!(report.state, SampleState::Partial);
}

#[tokio::test]
async fn expired_sample_is_unknown_without_a_dispatched_rpc() {
    let mock = Mock::new(1, 1);
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 1).unwrap();
    let mut cancel = std::pin::pin!(pending());
    let mut collector = Collector::new(&request, 1, cancel.as_mut(), Instant::now);
    collector.deadline = Instant::now();
    collector.collect(&mock, &mock.pins, &request).await;
    let report = collector.finish();
    assert!(mock.calls.borrow().is_empty());
    assert_eq!(report.total_reads(), SampleReads::default());
    assert_eq!(report.expected_sources(), None);
    assert_eq!(report.expected_queues(), None);
    assert_eq!(report.missing_queues(), None);
    assert_eq!(report.failures[0].kind, Failure::Timeout);
}

#[tokio::test]
async fn bad_offsets_cannot_look_like_measured_zero() {
    for (maximum, commit) in [(-1, 1), (1, -1), (2, 3)] {
        let mock = Mock::new(1, 1);
        mock.set(0, Ok(stats("b00", 1, maximum, commit)));
        let report = mock.sample().await;
        assert_eq!(report.queues[0].lag(), None);
        assert_eq!(report.failures[0].kind, Failure::InvalidOffset);
        assert_eq!(report.state, SampleState::Partial);
    }
}

#[tokio::test]
async fn retry_failure_still_exposes_independent_topic_expectations_without_broker_reads() {
    let mut mock = Mock::new(2, 3);
    mock.retry = TopicRouteData::default();
    let report = mock.sample().await;
    assert_eq!(report.expected_sources(), Some(2));
    assert_eq!(report.expected_queues(), Some(6));
    assert_eq!(report.missing_queues(), Some(6));
    assert_eq!(report.state, SampleState::Failed);
    assert_eq!(report.route, None);
    assert_eq!(*mock.calls.borrow(), [106, 105, 105]);
}

#[tokio::test]
async fn synchronous_decode_after_cutoff_never_counts_as_success() {
    for (before, elapsed, stopped) in [
        (Duration::ZERO, TIMEOUT, false),
        (DEADLINE - Duration::from_secs(1), Duration::from_millis(1001), true),
    ] {
        let start = Instant::now();
        let clock = Cell::new(start);
        let request = QueueSampleRequest::try_new("east", "billing", "Orders", 1).unwrap();
        let mut cancel = std::pin::pin!(pending());
        let mut collector = Collector::new(&request, 1, cancel.as_mut(), || clock.get());
        clock.set(start + before);
        // No await inside the future: decoding occupies a single poll so a
        // timeout wrapper cannot preempt it.
        let result = collector
            .read(Stage::Statistics, async {
                clock.set(clock.get() + elapsed);
                Ok(7)
            })
            .await;
        assert_eq!(result, Err(Failure::Timeout));
        assert_eq!(collector.stopped, stopped);
        assert_eq!(
            collector.sample.total_reads(),
            SampleReads {
                attempted: 1,
                succeeded: 0
            }
        );
        let later = collector.read(Stage::Statistics, async { Ok(8) }).await;
        if stopped {
            assert_eq!(later, Err(Failure::Timeout));
            assert_eq!(collector.sample.total_reads().attempted, 1);
        } else {
            assert_eq!(later, Ok(8));
        }
    }
}

#[tokio::test]
async fn final_local_processing_past_deadline_cannot_report_complete() {
    let mock = Mock::new(1, 1);
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 1).unwrap();
    let clock = Cell::new(Instant::now());
    let mut cancel = std::pin::pin!(pending());
    let mut collector = Collector::new(&request, 1, cancel.as_mut(), || clock.get());
    collector.collect(&mock, &mock.pins, &request).await;
    clock.set(clock.get() + DEADLINE);
    let report = collector.finish();
    assert_eq!(report.state, SampleState::Partial);
    assert_eq!(report.total_reads().succeeded, 4);
    assert_eq!(report.failures[0].kind, Failure::Timeout);
}

#[tokio::test]
async fn shared_topic_replica_in_another_cluster_is_never_a_target() {
    let mut mock = Mock::new(1, 1);
    let other = BrokerData::new(
        "west".into(),
        "master-down".into(),
        HashMap::from([(1, "unselected:10911".into())]),
        None,
    );
    mock.info
        .cluster_addr_table
        .as_mut()
        .unwrap()
        .insert("west".into(), ["master-down".into()].into());
    mock.info
        .broker_addr_table
        .as_mut()
        .unwrap()
        .insert("master-down".into(), other.clone());
    assert!(mock.pins.matches_discovery(&mock.info));
    for route in [&mut mock.retry, &mut mock.topic] {
        route.broker_datas.push(other.clone());
        route.queue_datas.push(QueueData::new("master-down".into(), 4, 0, 4, 0));
    }
    let report = mock.sample().await;
    assert_eq!(report.state, SampleState::Complete);
    assert_eq!(report.expected_sources(), Some(1));
    assert_eq!(report.expected_queues(), Some(1));
    assert_eq!(report.queues[0].broker_name, "b00");
    assert_eq!(*mock.calls.borrow(), [106, 105, 105, 208]);

    // An unrelated replica must still agree with its 106 endpoint.
    mock.calls.borrow_mut().clear();
    mock.topic.broker_datas[1]
        .broker_addrs_mut()
        .insert(1, "private-0:10911".into());
    let report = mock.sample().await;
    assert_eq!(report.state, SampleState::Failed);
    assert_eq!(report.failures[0].kind, Failure::Mismatch);
    assert_eq!(*mock.calls.borrow(), [106, 105, 105]);
}

#[tokio::test]
async fn watch_drains_the_admitted_read_and_stops_before_another() {
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10_000).unwrap();
    let signal = Notify::new();
    let mut cancelled = std::pin::pin!(signal.notified());
    let mut collector = Collector::new(&request, 0, cancelled.as_mut(), Instant::now);
    collector.policy = ReadPolicy::Watch;
    let result = collector
        .read(Stage::Identity, async {
            signal.notify_one();
            tokio::task::yield_now().await;
            Ok(42)
        })
        .await;
    assert_eq!(result, Ok(42));
    assert_eq!(
        collector.read(Stage::RetryRoute, async { Ok(17) }).await,
        Err(Failure::Cancelled)
    );
    let sample = collector.finish();
    assert_eq!(sample.state, SampleState::Cancelled);
    assert_eq!(
        sample.total_reads(),
        SampleReads {
            attempted: 1,
            succeeded: 1
        }
    );
}

#[tokio::test]
async fn watch_global_deadline_blocks_even_the_first_rpc() {
    let mock = Mock::new(1, 1);
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10_000).unwrap();
    let report = watch(&mock, &mock.pins, &request, 1234, std::time::Instant::now(), pending()).await;
    assert!(mock.calls.borrow().is_empty());
    assert_eq!(report.failures[0].kind, Failure::Timeout);
}

#[tokio::test]
async fn watch_does_not_dispatch_a_second_source_after_denial_or_identity_mismatch() {
    for kind in [Failure::Denied, Failure::Mismatch] {
        let mock = Mock::new(2, 1);
        mock.set(0, Err(kind));
        let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10_000).unwrap();
        let report = watch(
            &mock,
            &mock.pins,
            &request,
            1234,
            std::time::Instant::now() + DEADLINE,
            pending(),
        )
        .await;
        assert_eq!(report.failures[0].kind, kind);
        assert_eq!(*mock.calls.borrow(), [106, 105, 105, 208]);
    }
}

#[tokio::test]
async fn snapshot_fingerprints_bind_verified_targets_layout_and_mapping_without_extra_reads() {
    async fn tag(source: Mock, key: u8) -> String {
        let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10000).unwrap();
        let mapping = SnapshotMapping::try_new(&[key; 32]).unwrap();
        let (sample, tag) = snapshot(&source, &source.pins, &request, 0, &mapping, std::future::pending()).await;
        assert_eq!(sample.state, SampleState::Complete);
        assert_eq!(*source.calls.borrow(), [106, 105, 105, 208, 208]);
        tag.unwrap()
    }
    let expected = tag(Mock::new(2, 1), 7).await;
    let mut reversed = Mock::new(2, 1);
    reversed.topic.broker_datas.reverse();
    reversed.retry.queue_datas.reverse();
    assert_eq!(expected, tag(reversed, 7).await);
    assert_ne!(expected, tag(Mock::on_port(2, 1, 10912), 7).await);
    assert_ne!(expected, tag(Mock::new(2, 2), 7).await);
    assert_ne!(expected, tag(Mock::new(2, 1), 8).await);
    let mut bad = Mock::new(2, 1);
    bad.topic.queue_datas.clear();
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 10000).unwrap();
    let mapping = SnapshotMapping::try_new(&[7; 32]).unwrap();
    assert_ne!(
        mapping.pseudonym(SnapshotField::Topic, "same"),
        mapping.pseudonym(SnapshotField::Group, "same")
    );
    let (_, tag) = snapshot(&bad, &bad.pins, &request, 0, &mapping, std::future::pending()).await;
    assert!(tag.is_none());
    assert_eq!(*bad.calls.borrow(), [106, 105, 105]);
}
