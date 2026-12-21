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

//! Topic and subscription metadata pagination, wire headers, and snapshot assembly.

use super::*;
use bytes::Bytes;
use rocketmq_protocol::protocol::body::subscription_group_wrapper::SubscriptionGroupWrapper;
use rocketmq_protocol::protocol::body::topic_info_wrapper::TopicConfigSerializeWrapper;
use rocketmq_protocol::protocol::header::get_all_subscription_group_request_header::GetAllSubscriptionGroupRequestHeader;
use rocketmq_protocol::protocol::header::get_all_topic_config_request_header::GetAllTopicConfigRequestHeader;
use rocketmq_protocol::protocol::DataVersion;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataPageAction {
    Continue,
    Complete,
    Restart,
}

#[derive(Default)]
struct TopicMetadataAccumulator {
    sequence: i32,
    version: Option<DataVersion>,
    configs: HashMap<CheetahString, TopicConfig>,
}

impl TopicMetadataAccumulator {
    fn merge(&mut self, mut page: TopicConfigSerializeWrapper, total: Option<i32>) -> ClientResult<MetadataPageAction> {
        validate_metadata_total(total, "totalTopicNum")?;
        let page_version = page.data_version().cloned();
        if self.version.is_some() && self.version != page_version {
            self.sequence = 0;
            self.version = page_version;
            self.configs.clear();
            return Ok(MetadataPageAction::Restart);
        }
        if self.version.is_none() {
            self.version = page_version;
        }
        let entries = page.take_topic_config_table().unwrap_or_default();
        let received = i32::try_from(entries.len())
            .map_err(|_| ClientError::response_process_failed("getAllTopicConfig", "page entry count exceeds i32"))?;
        self.sequence = self
            .sequence
            .checked_add(received)
            .ok_or_else(|| ClientError::response_process_failed("getAllTopicConfig", "metadata sequence overflow"))?;
        self.configs.extend(entries);
        metadata_page_action(self.sequence, received, total, "getAllTopicConfig")
    }

    fn finish(self) -> TopicConfigSerializeWrapper {
        TopicConfigSerializeWrapper::new(Some(self.configs), self.version)
    }
}

#[derive(Default)]
struct SubscriptionMetadataAccumulator {
    sequence: i32,
    total: Option<i32>,
    version: Option<DataVersion>,
    groups: HashMap<CheetahString, SubscriptionGroupConfig>,
    forbidden: HashMap<CheetahString, HashMap<CheetahString, i32>>,
}

impl SubscriptionMetadataAccumulator {
    fn merge(&mut self, page: SubscriptionGroupWrapper, total: Option<i32>) -> ClientResult<MetadataPageAction> {
        validate_metadata_total(total, "totalGroupNum")?;
        let page_version = page.data_version.clone();
        if self.version.as_ref().is_some_and(|version| version != &page_version) {
            self.sequence = 0;
            self.version = Some(page_version);
            self.total = None;
            self.groups.clear();
            self.forbidden.clear();
            return Ok(MetadataPageAction::Restart);
        }
        if self.version.is_none() {
            self.version = Some(page_version);
        }
        // Older Brokers omit the total and return the entire table. Once a
        // snapshot is paged, losing or changing its count makes it incomplete.
        if self.total.is_some() && self.total != total {
            return Err(ClientError::response_process_failed(
                "getAllSubscriptionGroup",
                "group count changed within a metadata version",
            ));
        }
        self.total = total;
        let received = i32::try_from(page.subscription_group_table.len()).map_err(|_| {
            ClientError::response_process_failed("getAllSubscriptionGroup", "page entry count exceeds i32")
        })?;
        self.sequence = self.sequence.checked_add(received).ok_or_else(|| {
            ClientError::response_process_failed("getAllSubscriptionGroup", "metadata sequence overflow")
        })?;
        self.groups.extend(page.subscription_group_table);
        if self.groups.len() != self.sequence as usize || total.is_some_and(|count| self.sequence > count) {
            return Err(ClientError::response_process_failed(
                "getAllSubscriptionGroup",
                "duplicate groups or too many groups in metadata pages",
            ));
        }
        self.forbidden.extend(page.forbidden_table);
        metadata_page_action(self.sequence, received, total, "getAllSubscriptionGroup")
    }

    fn finish(self) -> SubscriptionGroupWrapper {
        SubscriptionGroupWrapper {
            subscription_group_table: self.groups,
            forbidden_table: self.forbidden,
            data_version: self.version.unwrap_or_default(),
        }
    }
}

fn validate_metadata_total(total: Option<i32>, field: &'static str) -> ClientResult<()> {
    if total.is_some_and(|value| value < 0) {
        return Err(ClientError::response_process_failed(
            "metadata pagination",
            format!("{field} cannot be negative"),
        ));
    }
    Ok(())
}

fn metadata_page_action(
    sequence: i32,
    received: i32,
    total: Option<i32>,
    operation: &'static str,
) -> ClientResult<MetadataPageAction> {
    let Some(total) = total else {
        return Ok(MetadataPageAction::Complete);
    };
    // Sequence counts entries already read. The advertised total is a
    // count too, so total - 1 means one entry is still missing.
    if sequence >= total {
        return Ok(MetadataPageAction::Complete);
    }
    if received == 0 {
        return Err(ClientError::response_process_failed(
            operation,
            "server returned an empty page before the advertised total",
        ));
    }
    Ok(MetadataPageAction::Continue)
}

fn metadata_data_version(version: Option<&DataVersion>) -> ClientResult<Option<CheetahString>> {
    let encoded = match version {
        Some(version) => serde_json::to_string(version)
            .map(CheetahString::from_string)
            .map_err(|error| ClientError::response_process_source("metadata dataVersion", error))?,
        None => CheetahString::new(),
    };
    Ok(Some(encoded))
}

fn topic_metadata_request_header(
    accumulator: &TopicMetadataAccumulator,
    page_size: i32,
) -> ClientResult<GetAllTopicConfigRequestHeader> {
    Ok(GetAllTopicConfigRequestHeader {
        topic_seq: accumulator.sequence,
        data_version: metadata_data_version(accumulator.version.as_ref())?,
        max_topic_num: Some(page_size),
    })
}

fn subscription_metadata_request_header(
    accumulator: &SubscriptionMetadataAccumulator,
    page_size: i32,
) -> ClientResult<GetAllSubscriptionGroupRequestHeader> {
    Ok(GetAllSubscriptionGroupRequestHeader {
        group_seq: accumulator.sequence,
        data_version: metadata_data_version(accumulator.version.as_ref())?,
        max_group_num: Some(page_size),
    })
}

fn metadata_total(response: &RemotingCommand, field: &'static str) -> ClientResult<Option<i32>> {
    response
        .ext_fields()
        .and_then(|fields| fields.get(field))
        .map(|value| {
            value
                .parse::<i32>()
                .map_err(|error| ClientError::response_process_source("metadata pagination response", error))
        })
        .transpose()
}

fn metadata_remaining_timeout(started: Instant, timeout_millis: u64, operation: &'static str) -> ClientResult<u64> {
    let elapsed = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    timeout_millis
        .checked_sub(elapsed)
        .filter(|remaining| *remaining > 0)
        .ok_or(ClientError::timeout(operation, timeout_millis))
}

#[derive(Clone, Copy)]
enum MetadataKind {
    Topics,
    Subscriptions,
}

impl MetadataKind {
    fn operation(self) -> &'static str {
        match self {
            Self::Topics => "getAllTopicConfig",
            Self::Subscriptions => "getAllSubscriptionGroup",
        }
    }

    fn transport_operation(self) -> &'static str {
        match self {
            Self::Topics => "get_all_topic_config",
            Self::Subscriptions => "get_all_subscription_group_config",
        }
    }

    fn total_field(self) -> &'static str {
        match self {
            Self::Topics => "totalTopicNum",
            Self::Subscriptions => "totalGroupNum",
        }
    }
}

// A version restart consumes the original operation budget, never a fresh timeout.
struct MetadataRead {
    kind: MetadataKind,
    started: Instant,
    timeout_millis: u64,
    page_size: i32,
}

impl MetadataRead {
    fn new(kind: MetadataKind, api: &MQClientAPIImpl, timeout_millis: u64) -> ClientResult<Self> {
        let started = Instant::now();
        let page_size = i32::try_from(api.client_config.max_page_size_in_get_metadata)
            .map_err(|source| ClientError::config_invalid_source("max_page_size_in_get_metadata", true, source))?;
        Ok(Self {
            kind,
            started,
            timeout_millis,
            page_size,
        })
    }

    async fn fetch(
        &self,
        api: &MQClientAPIImpl,
        addr: &CheetahString,
        request: RemotingCommand,
    ) -> ClientResult<(Option<i32>, Bytes)> {
        let remaining = metadata_remaining_timeout(self.started, self.timeout_millis, self.kind.operation())?;
        let outcome = api.remoting_client.invoke_request(Some(addr), request, remaining).await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(admin_request_error(
                    self.kind.transport_operation(),
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(admin_request_error(
                    self.kind.transport_operation(),
                    RetryInput::Contract(contract),
                ));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        self.decode_response(response)
    }

    fn decode_response(&self, mut response: RemotingCommand) -> ClientResult<(Option<i32>, Bytes)> {
        if ResponseCode::from(response.code()) != ResponseCode::Success {
            return Err(mq_client_err!(
                response.code(),
                response.remark().map_or(String::new(), ToString::to_string)
            ));
        }
        let total = metadata_total(&response, self.kind.total_field())?;
        let body = response.take_body().ok_or_else(|| {
            ClientError::response_process_failed(self.kind.operation(), "successful response has no body")
        })?;
        Ok((total, body))
    }
}

// SubscriptionGroupConfig supplies creation defaults on decode. For
// diagnosis we need to distinguish a missing field from an explicit true.
// Decode only the evidence relevant to the selected group.
#[cfg(feature = "admin-read")]
#[derive(serde::Deserialize)]
struct EnablementPage {
    #[serde(rename = "subscriptionGroupTable")]
    groups: HashMap<String, EnablementRow>,
}

#[cfg(feature = "admin-read")]
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct EnablementRow {
    group_name: String,
    consume_enable: Option<bool>,
}

#[cfg(feature = "admin-read")]
impl EnablementPage {
    fn observed(&self, group: &str) -> ClientResult<Option<bool>> {
        if self
            .groups
            .iter()
            .any(|(name, row)| name.is_empty() || row.group_name != *name)
        {
            return Err(ClientError::response_process_failed(
                "getAllSubscriptionGroup",
                "invalid group identity",
            ));
        }
        self.groups
            .get(group)
            .map(|row| {
                row.consume_enable.ok_or_else(|| {
                    ClientError::response_process_failed("getAllSubscriptionGroup", "missing consumeEnable")
                })
            })
            .transpose()
    }
}

impl MQClientAPIImpl {
    /// A planned bulk read reserves exactly one call. A legacy Broker omits
    /// the total, while a paginating Broker can report a larger table.
    #[cfg(feature = "admin-read")]
    pub(crate) async fn single_topic_table(
        &self,
        addr: &CheetahString,
        timeout_millis: u64,
    ) -> ClientResult<HashMap<CheetahString, TopicConfig>> {
        let read = MetadataRead::new(MetadataKind::Topics, self, timeout_millis)?;
        let request = self.create_request_command(
            RequestCode::GetAllTopicConfig,
            topic_metadata_request_header(&TopicMetadataAccumulator::default(), read.page_size)?,
        );
        let (total, body) = read.fetch(self, addr, request).await?;
        let mut page = TopicConfigSerializeWrapper::decode(&body)?;
        let table = page.take_topic_config_table().ok_or_else(|| {
            ClientError::response_process_failed(read.kind.operation(), "missing topic configuration table")
        })?;
        read.check_complete(total, table.len())?;
        Ok(table)
    }

    #[cfg(feature = "admin-read")]
    pub(crate) async fn single_subscription_table(
        &self,
        addr: &CheetahString,
        timeout_millis: u64,
    ) -> ClientResult<HashMap<CheetahString, SubscriptionGroupConfig>> {
        let (read, total, body) = self.subscription_page(addr, timeout_millis).await?;
        let table = SubscriptionGroupWrapper::decode(&body)?.subscription_group_table;
        read.check_complete(total, table.len())?;
        Ok(table)
    }

    #[cfg(feature = "admin-read")]
    async fn subscription_page(
        &self,
        addr: &CheetahString,
        timeout_millis: u64,
    ) -> ClientResult<(MetadataRead, Option<i32>, Bytes)> {
        let read = MetadataRead::new(MetadataKind::Subscriptions, self, timeout_millis)?;
        let request = self.create_request_command(
            RequestCode::GetAllSubscriptionGroupConfig,
            subscription_metadata_request_header(&SubscriptionMetadataAccumulator::default(), read.page_size)?,
        );
        let (total, body) = read.fetch(self, addr, request).await?;
        Ok((read, total, body))
    }

    #[cfg(feature = "admin-read")]
    pub(crate) async fn group_enablement(
        &self,
        addr: &CheetahString,
        group: &str,
        timeout_millis: u64,
    ) -> ClientResult<Option<bool>> {
        let (read, total, body) = self.subscription_page(addr, timeout_millis).await?;
        let page: EnablementPage = serde_json::from_slice(&body).map_err(|_| {
            ClientError::response_process_failed(read.kind.operation(), "invalid group configuration table")
        })?;
        read.check_complete(total, page.groups.len())?;
        page.observed(group)
    }

    pub(crate) async fn get_all_topic_config(
        &self,
        addr: &CheetahString,
        timeout_millis: u64,
    ) -> ClientResult<TopicConfigSerializeWrapper> {
        let read = MetadataRead::new(MetadataKind::Topics, self, timeout_millis)?;
        let mut accumulator = TopicMetadataAccumulator::default();
        loop {
            let request = self.create_request_command(
                RequestCode::GetAllTopicConfig,
                topic_metadata_request_header(&accumulator, read.page_size)?,
            );
            let (total, body) = read.fetch(self, addr, request).await?;
            let page = TopicConfigSerializeWrapper::decode(body.as_ref())?;
            match accumulator.merge(page, total)? {
                MetadataPageAction::Complete => return Ok(accumulator.finish()),
                MetadataPageAction::Continue | MetadataPageAction::Restart => {}
            }
        }
    }

    pub(crate) async fn get_all_subscription_group_config(
        &self,
        addr: &CheetahString,
        timeout_millis: u64,
    ) -> ClientResult<SubscriptionGroupWrapper> {
        let read = MetadataRead::new(MetadataKind::Subscriptions, self, timeout_millis)?;
        let mut accumulator = SubscriptionMetadataAccumulator::default();
        loop {
            let request = self.create_request_command(
                RequestCode::GetAllSubscriptionGroupConfig,
                subscription_metadata_request_header(&accumulator, read.page_size)?,
            );
            let (total, body) = read.fetch(self, addr, request).await?;
            let page = SubscriptionGroupWrapper::decode(body.as_ref())?;
            match accumulator.merge(page, total)? {
                MetadataPageAction::Complete => return Ok(accumulator.finish()),
                MetadataPageAction::Continue | MetadataPageAction::Restart => {}
            }
        }
    }
}

#[cfg(feature = "admin-read")]
impl MetadataRead {
    fn check_complete(&self, total: Option<i32>, received: usize) -> ClientResult<()> {
        if total.is_some_and(|count| usize::try_from(count) != Ok(received)) {
            return Err(ClientError::response_process_failed(
                self.kind.operation(),
                "incomplete metadata table in a single-request read",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod metadata_pagination_tests {
    use super::*;

    #[cfg(feature = "admin-read")]
    #[test]
    fn group_enablement_distinguishes_absent_unmeasured_and_observed() {
        let page: EnablementPage = serde_json::from_value(serde_json::json!({
            "subscriptionGroupTable": {
                "a": {"groupName": "a", "consumeEnable": true},
                "b": {"groupName": "b", "consumeEnable": false},
                "c": {"groupName": "c"},
                "d": {"groupName": "d", "consumeEnable": null}
            }
        }))
        .unwrap();
        assert_eq!(page.observed("a").unwrap(), Some(true));
        assert_eq!(page.observed("b").unwrap(), Some(false));
        assert!(page.observed("c").is_err());
        assert!(page.observed("d").is_err());
        assert_eq!(page.observed("absent").unwrap(), None);
    }

    #[cfg(feature = "admin-read")]
    #[test]
    fn group_enablement_never_uses_a_mismatched_identity() {
        let page: EnablementPage = serde_json::from_value(serde_json::json!({
            "subscriptionGroupTable": {"a": {"groupName": "different", "consumeEnable": false}}
        }))
        .unwrap();
        let error = page.observed("a").unwrap_err();
        assert!(!error.to_string().contains("different"));
        assert!(page.observed("different").is_err());
    }

    #[cfg(feature = "admin-read")]
    #[test]
    fn a_single_request_only_accepts_complete_or_legacy_tables() {
        for kind in [MetadataKind::Topics, MetadataKind::Subscriptions] {
            let read = MetadataRead {
                kind,
                started: Instant::now(),
                timeout_millis: 1_000,
                page_size: 2,
            };
            assert!(read.check_complete(None, 2).is_ok());
            assert!(read.check_complete(Some(0), 0).is_ok());
            assert!(read.check_complete(Some(2), 2).is_ok());
            assert!(read.check_complete(Some(3), 2).is_err());
            assert!(read.check_complete(Some(1), 2).is_err());
            assert!(read.check_complete(Some(-1), 0).is_err());
        }
    }

    #[test]
    fn metadata_response_validation_preserves_legacy_bodies_and_rejects_incomplete_pages() {
        for kind in [MetadataKind::Topics, MetadataKind::Subscriptions] {
            let read = MetadataRead {
                kind,
                started: Instant::now(),
                timeout_millis: 1_000,
                page_size: 37,
            };
            let response = RemotingCommand::create_success_response_command().set_body("{}");
            let (total, body) = read.decode_response(response).unwrap();
            assert_eq!(total, None);
            assert_eq!(body.as_ref(), b"{}");

            assert!(read
                .decode_response(RemotingCommand::create_success_response_command())
                .is_err());
            let mut response = RemotingCommand::create_success_response_command().set_body("{}");
            response.add_ext_field(kind.total_field(), "invalid");
            assert!(read.decode_response(response).is_err());
            let response =
                RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission).set_body("{}");
            assert!(read.decode_response(response).is_err());
        }
    }

    #[test]
    fn metadata_version_restarts_share_the_original_timeout() {
        let started = Instant::now() - Duration::from_secs(2);
        for kind in [MetadataKind::Topics, MetadataKind::Subscriptions] {
            let error = metadata_remaining_timeout(started, 1_000, kind.operation()).unwrap_err();
            assert!(error.is(&rocketmq_error::CORE_OPERATION_TIMED_OUT));
        }
    }

    fn topic_page(version: &DataVersion, names: &[&str]) -> TopicConfigSerializeWrapper {
        TopicConfigSerializeWrapper::new(
            Some(
                names
                    .iter()
                    .map(|name| (CheetahString::from_slice(name), TopicConfig::default()))
                    .collect(),
            ),
            Some(version.clone()),
        )
    }

    fn group_page(version: &DataVersion, names: &[&str]) -> SubscriptionGroupWrapper {
        SubscriptionGroupWrapper {
            subscription_group_table: names
                .iter()
                .map(|name| (CheetahString::from_slice(name), SubscriptionGroupConfig::default()))
                .collect(),
            forbidden_table: HashMap::new(),
            data_version: version.clone(),
        }
    }

    #[test]
    fn configured_page_size_enters_topic_and_group_headers() {
        let topic = topic_metadata_request_header(&TopicMetadataAccumulator::default(), 37).expect("topic header");
        let group = subscription_metadata_request_header(&SubscriptionMetadataAccumulator::default(), 37)
            .expect("group header");

        assert_eq!(topic.topic_seq, 0);
        assert_eq!(topic.max_topic_num, Some(37));
        assert_eq!(group.group_seq, 0);
        assert_eq!(group.max_group_num, Some(37));
    }

    #[test]
    fn topic_pages_are_assembled_and_old_server_fallback_is_complete() {
        let version = DataVersion::with_values(1, 2, 3);
        let mut paged = TopicMetadataAccumulator::default();
        assert_eq!(
            paged
                .merge(topic_page(&version, &["a", "b", "c"]), Some(4))
                .expect("first page"),
            MetadataPageAction::Continue
        );
        assert_eq!(
            paged.merge(topic_page(&version, &["d"]), Some(4)).expect("second page"),
            MetadataPageAction::Complete
        );
        assert_eq!(paged.finish().topic_config_table().map(HashMap::len), Some(4));

        let mut legacy = TopicMetadataAccumulator::default();
        assert_eq!(
            legacy
                .merge(topic_page(&version, &["all"]), None)
                .expect("legacy response"),
            MetadataPageAction::Complete
        );
    }

    #[test]
    fn a_single_remaining_group_requires_one_more_page() {
        let version = DataVersion::with_values(1, 2, 3);
        let mut groups = SubscriptionMetadataAccumulator::default();
        assert_eq!(
            groups.merge(group_page(&version, &["a"]), Some(2)).unwrap(),
            MetadataPageAction::Continue
        );
        assert_eq!(subscription_metadata_request_header(&groups, 1).unwrap().group_seq, 1);
        assert_eq!(
            groups.merge(group_page(&version, &["b"]), Some(2)).unwrap(),
            MetadataPageAction::Complete
        );
        assert_eq!(groups.finish().subscription_group_table.len(), 2);

        for (names, total) in [(&[][..], None), (&["a"][..], None), (&[][..], Some(0))] {
            let mut legacy = SubscriptionMetadataAccumulator::default();
            assert_eq!(
                legacy.merge(group_page(&version, names), total).unwrap(),
                MetadataPageAction::Complete
            );
        }
    }

    #[test]
    fn incomplete_or_inconsistent_group_pages_cannot_prove_absence() {
        let version = DataVersion::with_values(1, 2, 3);
        assert!(SubscriptionMetadataAccumulator::default()
            .merge(group_page(&version, &[]), Some(1))
            .is_err());
        assert!(SubscriptionMetadataAccumulator::default()
            .merge(group_page(&version, &["a"]), Some(0))
            .is_err());
        for (names, total) in [
            (&[][..], Some(3)),
            (&["a"][..], Some(3)),
            (&["b"][..], Some(2)),
            (&["b"][..], None),
        ] {
            let mut groups = SubscriptionMetadataAccumulator::default();
            assert_eq!(
                groups.merge(group_page(&version, &["a"]), Some(3)).unwrap(),
                MetadataPageAction::Continue
            );
            assert!(groups.merge(group_page(&version, names), total).is_err());
        }
    }

    #[test]
    fn version_change_restarts_group_pagination_without_mixing_snapshots() {
        let first = DataVersion::with_values(1, 2, 3);
        let second = DataVersion::with_values(2, 3, 4);
        let mut groups = SubscriptionMetadataAccumulator::default();
        assert_eq!(
            groups
                .merge(group_page(&first, &["a", "b"]), Some(5))
                .expect("first page"),
            MetadataPageAction::Continue
        );
        assert_eq!(
            groups
                .merge(group_page(&second, &["stale"]), Some(5))
                .expect("version transition"),
            MetadataPageAction::Restart
        );
        assert_eq!(groups.sequence, 0);
        assert!(groups.groups.is_empty());
        assert_eq!(groups.version.as_ref(), Some(&second));
    }
}
