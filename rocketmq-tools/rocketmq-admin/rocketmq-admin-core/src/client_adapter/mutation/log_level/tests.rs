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
use crate::core::broker::BrokerLogLevel;
use rocketmq_protocol::protocol::body::kv_table::KVTable;

const LOGGER: &str = "rocketmq_broker::processor";
const OPERATION: &str = "new-request";
const NOW: u64 = 1_800_000_000_000;

fn pins() -> DoctorRequest {
    DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "east".into(),
        "orders".into(),
        [
            ("a".into(), "127.0.0.1:10911".into()),
            ("b".into(), "127.0.0.1:10931".into()),
        ]
        .into(),
    )
    .unwrap()
}

fn request() -> BrokerLogFilterOverride {
    BrokerLogFilterOverride::try_new(LOGGER, BrokerLogLevel::Debug, 60).unwrap()
}

fn reply(extra: &[(&str, &str)]) -> KVTable {
    let mut table = KVTable::default();
    for &(key, value) in [
        ("sreLogFilterControlSupported", "true"),
        ("sreLogFilterEffective", "info"),
        ("authDiagnosticsSupported", "true"),
        ("authAuthenticationEnabled", "true"),
        ("authAuthorizationEnabled", "true"),
        ("sreLoggerTargetInstance", "private-deployment"),
        ("sreLoggerTargetGeneration", "0123456789abcdef0123456789abcdef"),
        ("sreLoggerSoftwareVersion", "1.2.3"),
    ]
    .iter()
    .chain(extra)
    {
        table.table.insert(key.into(), value.into());
    }
    table
}

fn read(runtime: &KVTable) -> Observation {
    project(&pins(), "a", &request(), runtime).unwrap()
}

#[test]
fn review_exposes_only_a_stable_fingerprint_and_typed_evidence() {
    let state = read(&reply(&[])).state;
    assert_eq!(state.current, Some(BrokerLogLevel::Info));
    assert_eq!(state.identity.len(), 64);
    assert!(state
        .identity
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    let shown = format!("{state:?}");
    assert!(!shown.contains("127.0.0.1"));
    assert!(!shown.contains("private-deployment"));
    assert_eq!(state, read(&reply(&[("sreDiagnosticsObservedAtMillis", "123")])).state);
    let changed = BrokerLogFilterOverride::try_new(LOGGER, BrokerLogLevel::Debug, 61).unwrap();
    assert_ne!(state, project(&pins(), "a", &changed, &reply(&[])).unwrap().state);
    assert_ne!(state, project(&pins(), "b", &request(), &reply(&[])).unwrap().state);
    let other = DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "east".into(),
        "orders".into(),
        [
            ("a".into(), "127.0.0.1:10911".into()),
            ("b".into(), "127.0.0.1:10951".into()),
        ]
        .into(),
    )
    .unwrap();
    assert_ne!(state, project(&other, "a", &request(), &reply(&[])).unwrap().state);
    for field in [
        ("sreLogFilterEffective", "info,unrelated=debug"),
        ("sreLoggerTargetGeneration", "1123456789abcdef0123456789abcdef"),
        ("sreLogFilterLastCompletedOperationId", "other-request"),
    ] {
        let changed = read(&reply(&[field]));
        assert_eq!(changed.state.current, state.current);
        assert_eq!(check(&changed, &state, OPERATION), Err(LogLevelError::Changed));
    }
}

#[test]
fn current_level_never_mistakes_a_filtered_target_for_its_fallback() {
    for (filter, expected) in [
        ("info,rocketmq_broker=warn", None),
        ("info,rocketmq_broker::processor=trace", None),
        ("info,rocketmq_broker::processor", None),
        ("info,rocketmq_broker::processor[span]=debug", None),
        ("info,some_other_target=trace", Some(BrokerLogLevel::Info)),
        ("warn,rocketmq_broker=debug", Some(BrokerLogLevel::Debug)),
        (
            "info,rocketmq_broker=warn,rocketmq_broker::processor=debug",
            Some(BrokerLogLevel::Debug),
        ),
    ] {
        assert_eq!(
            read(&reply(&[("sreLogFilterEffective", filter)])).state.current,
            expected,
            "{filter}"
        );
    }
}

#[test]
fn incomplete_evidence_and_any_sign_of_an_owner_block_the_write() {
    let before = read(&reply(&[]));
    assert_eq!(check(&before, &before.state, OPERATION), Ok(()));
    let other = read(&KVTable::default());
    assert_eq!(check(&other, &other.state, OPERATION), Err(LogLevelError::Unsupported));
    for (key, value, error) in [
        ("sreLogFilterControlSupported", "false", LogLevelError::ReloadDisabled),
        (
            "authDiagnosticsSupported",
            "false",
            LogLevelError::AuthenticationDisabled,
        ),
        (
            "authAuthenticationEnabled",
            "false",
            LogLevelError::AuthenticationDisabled,
        ),
        (
            "authAuthorizationEnabled",
            "false",
            LogLevelError::AuthorizationDisabled,
        ),
        ("authAuthorizationEnabled", "yes", LogLevelError::AuthorizationDisabled),
        ("sreLogFilterActiveOperationId", "another", LogLevelError::Active),
        ("sreLogFilterActiveOperationId", "", LogLevelError::Active),
        ("sreLogFilterActiveOperationId", OPERATION, LogLevelError::Active),
        ("sreLogFilterExpiresAtMillis", "1", LogLevelError::Active),
        ("sreLogFilterExpiresAtMillis", "broken", LogLevelError::Active),
        (
            "sreLogFilterLastCompletedOperationId",
            OPERATION,
            LogLevelError::Changed,
        ),
    ] {
        let current = read(&reply(&[(key, value)]));
        assert_eq!(check(&current, &current.state, OPERATION), Err(error));
        assert_eq!(check(&current, &before.state, OPERATION), Err(error));
    }
    for key in ["sreLogFilterEffective", "sreLoggerTargetGeneration"] {
        let mut runtime = reply(&[]);
        runtime.table.remove(key);
        assert!(matches!(
            project(&pins(), "a", &request(), &runtime),
            Err(LogLevelError::Unavailable)
        ));
    }
}

#[test]
fn verified_expiry_requires_the_complete_effect_and_same_target() {
    let before = read(&reply(&[]));
    let mut runtime = reply(&[
        ("sreLogFilterActiveOperationId", OPERATION),
        ("sreLogFilterEffective", "info,rocketmq_broker::processor=debug"),
        ("sreLogFilterExpiresAtMillis", "1800000059999"),
    ]);
    let verify = |runtime: &KVTable| before.verify(&read(runtime), runtime, &request(), OPERATION, NOW, NOW + 5);
    assert_eq!(verify(&runtime), Ok(NOW + 59_999));
    for (key, value) in [
        ("sreLogFilterActiveOperationId", "other"),
        ("sreLogFilterExpiresAtMillis", "0"),
        ("sreLogFilterExpiresAtMillis", "1800000004000"),
        ("sreLogFilterExpiresAtMillis", "1800000900000"),
        ("sreLogFilterExpiresAtMillis", "18446744073709551615"),
        ("sreLogFilterExpiresAtMillis", "invalid"),
        ("sreLogFilterEffective", "debug"),
        (
            "sreLogFilterEffective",
            "info,rocketmq_broker::processor=debug,other=debug",
        ),
        ("sreLoggerTargetGeneration", "1123456789abcdef0123456789abcdef"),
        ("sreLogFilterLastCompletedOperationId", "concurrent"),
        ("authAuthenticationEnabled", "false"),
    ] {
        let mut changed = runtime.clone();
        changed.table.insert(key.into(), value.into());
        assert_eq!(verify(&changed), Err(LogLevelError::Unverified), "{key}");
    }
    runtime.table.remove("sreLogFilterExpiresAtMillis");
    assert_eq!(verify(&runtime), Err(LogLevelError::Unverified));
}

#[test]
fn use_the_broker_clock_for_the_deadline_and_keep_the_exact_milliseconds() {
    let before = read(&reply(&[("sreDiagnosticsObservedAtMillis", "1800000010000")]));
    let runtime = reply(&[
        ("sreDiagnosticsObservedAtMillis", "1800000010020"),
        ("sreLogFilterActiveOperationId", OPERATION),
        ("sreLogFilterEffective", "info,rocketmq_broker::processor=debug"),
        ("sreLogFilterExpiresAtMillis", "1800000070012"),
    ]);
    let after = read(&runtime);
    let verify = |received| before.verify(&after, &runtime, &request(), OPERATION, NOW, received);
    assert_eq!(verify(NOW + 23), Ok(NOW + 70_012));
    assert_eq!(verify(NOW + 70_013), Err(LogLevelError::Unverified));
}

#[test]
fn write_denials_rejections_and_transport_failures_stay_distinct() {
    use crate::client_adapter::services::errors::broker_response_failed;
    let response = |code: ResponseCode| ClientError::from_error(broker_response_failed("update", code.to_i32()));
    assert_eq!(write_error(response(ResponseCode::NoPermission)), LogLevelError::Denied);
    assert_eq!(
        write_error(response(ResponseCode::InvalidParameter)),
        LogLevelError::Rejected
    );
    assert_eq!(write_error(response(ResponseCode::SystemError)), LogLevelError::Unknown);
    let timeout = ClientError::from_error(rocketmq_error::Error::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT));
    assert_eq!(write_error(timeout), LogLevelError::Unknown);
}
