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
use crate::next::recording::time::At;

#[test]
fn bare_paths_are_never_implicitly_treated_as_credentials_or_contexts() {
    for name in [
        "prod",
        "not-recorded",
        "./live",
        "flight.rmqrec@-10m",
        "dir/with@sign/name",
    ] {
        assert!(matches!(Source::parse(name), Ok(Source::Recording(_))));
    }
    assert!(matches!(Source::parse("live"), Ok(Source::Live)));
    for name in ["prod:", "context:prod"] {
        assert!(matches!(Source::parse(name),Ok(Source::Named(context)) if context=="prod"));
    }
    for name in ["context:", "context:east/west", "bad name:", "a.rmqrec@invalid"] {
        assert!(Source::parse(name).is_err());
    }
}

#[test]
fn matching_logical_names_alone_cannot_prove_a_shared_live_timeline() {
    let point = |endpoint: &str| Observation {
        identity: Identity {
            context: None,
            registered: false,
            cluster: "DefaultCluster".into(),
        },
        masters: [("a".into(), endpoint.into())].into(),
        recorded: true,
        single_round: true,
        fields: Fields::default(),
        time: 0,
        truncated: false,
    };
    let first = point("127.0.0.1:10911");
    assert!(first.same_cluster(&point("127.0.0.1:10911")));
    assert!(!first.same_cluster(&point("127.0.0.1:20911")));
}

#[test]
fn matching_files_resolve_against_one_pinned_view() {
    let input = |value: &str| Input::Recording(At::parse(value).unwrap());
    assert!(input("saved@10:30").same_recording(&input("./saved@-2s")));
    assert!(!input("saved@10:30").same_recording(&input("different@10:30")));
}

#[test]
fn named_destination_requires_a_matching_address_prefix_before_lookup() {
    let address = "east:group/checkout".parse::<Address>().unwrap();
    let bad = Source::parse("west:").unwrap();
    assert!(matches!(
        bad.resolve(&TargetOptions::default(), Some(&address)),
        Err(Error::Usage(_))
    ));
}
