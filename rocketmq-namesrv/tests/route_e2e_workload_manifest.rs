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

#[path = "../benches/support/namesrv_harness.rs"]
mod namesrv_harness;

use std::collections::BTreeSet;
use std::path::PathBuf;

use cheetah_string::CheetahString;
use namesrv_harness::load_workload_manifest;
use namesrv_harness::network::BrokerRegistration;
use namesrv_harness::validate_workload_manifest;
use namesrv_harness::RegistrationChange;
use namesrv_harness::RouteWorkloadProfile;
use namesrv_harness::WorkloadOperation;
use rocketmq_model::utils::crc32_utils;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerBody;
use rocketmq_protocol::protocol::header::namesrv::register_broker_header::RegisterBrokerRequestHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("benches/fixtures/route_workloads.json")
}

#[test]
fn route_workload_manifest_covers_production_dimensions() {
    let manifest = load_workload_manifest(&fixture_path()).expect("workload fixture should parse");

    validate_workload_manifest(&manifest).expect("workload fixture should cover the required dimensions");
}

#[test]
fn manifest_registration_options_default_and_reject_unknown_change() {
    let manifest = load_workload_manifest(&fixture_path()).unwrap();
    let original = manifest.profile("smoke").unwrap();
    assert!(!original.compressed_register);
    assert_eq!(original.registration_change, RegistrationChange::Unchanged);

    let mut profile = serde_json::to_value(original).unwrap();
    profile["compressedRegister"] = true.into();
    for (name, expected) in [
        ("unchanged", RegistrationChange::Unchanged),
        ("version", RegistrationChange::Version),
        ("churn", RegistrationChange::Churn),
    ] {
        profile["registrationChange"] = name.into();
        let parsed: RouteWorkloadProfile = serde_json::from_value(profile.clone()).unwrap();
        assert!(parsed.compressed_register);
        assert_eq!(parsed.registration_change, expected);
    }
    profile["registrationChange"] = "versions".into();
    assert!(serde_json::from_value::<RouteWorkloadProfile>(profile).is_err());
}

fn decode_registration(request: &RemotingCommand, compressed: bool) -> (i64, BTreeSet<CheetahString>) {
    let header = request
        .decode_command_custom_header::<RegisterBrokerRequestHeader>()
        .unwrap();
    let wire = request.body().unwrap();
    assert_eq!(header.compressed, compressed);
    assert_eq!(header.body_crc32, crc32_utils::crc32(wire));
    let body = RegisterBrokerBody::decode(wire, header.compressed, request.rocketmq_version()).unwrap();
    let topics = body.topic_config_serialize_wrapper.topic_config_serialize_wrapper;
    for (name, config) in &topics.topic_config_table {
        assert_eq!(config.topic_name.as_ref(), Some(name));
    }
    (
        topics.data_version.counter(),
        topics.topic_config_table.into_keys().collect(),
    )
}

#[test]
fn registration_writes_encode_the_brokers_version_and_topic_set() {
    let manifest = load_workload_manifest(&fixture_path()).unwrap();
    let original = manifest.profile("smoke").unwrap();
    let indexes: Vec<_> = (0..200).collect();
    for compressed in [false, true] {
        for change in [
            RegistrationChange::Unchanged,
            RegistrationChange::Version,
            RegistrationChange::Churn,
        ] {
            let mut topics: Vec<_> = indexes
                .iter()
                .map(|index| CheetahString::from_string(format!("T{index}")))
                .collect();
            let profile = RouteWorkloadProfile {
                compressed_register: compressed,
                registration_change: change,
                ..original.clone()
            };
            let mut first = BrokerRegistration::new(&profile, 0, &indexes, &topics).unwrap();
            let mut second = BrokerRegistration::new(&profile, 1, &indexes, &topics).unwrap();
            let (version, mut previous) = decode_registration(&first.initial, compressed);
            assert_eq!(version, 1);
            assert_eq!(previous.len(), indexes.len());
            for round in 2..=3 {
                let request = first.next_request(&mut topics, 2).unwrap();
                let (version, names) = decode_registration(&request, compressed);
                assert_eq!(
                    version,
                    if change == RegistrationChange::Unchanged {
                        1
                    } else {
                        round
                    }
                );
                let replaced = if change == RegistrationChange::Churn { 2 } else { 0 };
                assert_eq!(previous.difference(&names).count(), replaced);
                assert_eq!(names.difference(&previous).count(), replaced);
                assert!(
                    names.contains(&topics[0]),
                    "reads must follow the first owner's current name"
                );
                previous = names;
            }
            let (version, _) = decode_registration(&second.next_request(&mut topics, 2).unwrap(), compressed);
            assert_eq!(version, if change == RegistrationChange::Unchanged { 1 } else { 2 });
        }
    }
}

#[test]
fn smoke_trace_is_deterministic_and_preserves_exact_mix() {
    let manifest = load_workload_manifest(&fixture_path()).expect("workload fixture should parse");
    let profile = manifest.profile("smoke").expect("smoke profile should exist");

    let first = profile.trace(manifest.seed);
    let second = profile.trace(manifest.seed);
    assert_eq!(first, second);
    assert_eq!(first.len(), profile.operations);
    assert_eq!(
        first
            .iter()
            .filter(|entry| entry.operation == WorkloadOperation::RegistrationWrite)
            .count(),
        profile.operations * profile.write_percent as usize / 100
    );
    assert_eq!(
        first.iter().filter(|entry| entry.zone).count(),
        profile.operations * profile.zone_percent as usize / 100
    );
    assert_eq!(
        first.iter().filter(|entry| entry.standard_json).count(),
        profile.operations * profile.standard_json_percent as usize / 100
    );
}
