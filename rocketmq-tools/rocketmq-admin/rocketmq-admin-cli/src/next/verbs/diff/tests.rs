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

#[test]
fn history_requires_a_complete_disable_on_the_same_registered_live_cluster() {
    use crate::next::render::{Cell, Record};
    use std::path::Path;
    let address = "prod:group/orders".parse::<Address>().unwrap();
    let observe = |recorded: bool, enabled: bool| {
        let mut row = Record::new("group/orders").broker("a");
        row.set("consume_enabled", enabled);
        Observation {
            identity: Identity {
                context: Some("prod".into()),
                registered: true,
                cluster: "East".into(),
            },
            masters: [("a".into(), "127.0.0.1:10911".into())].into(),
            single_round: true,
            recorded,
            time: if recorded { 1 } else { 2 },
            fields: Fields::from_rows(vec![row]),
            truncated: false,
        }
    };
    let hint = |from: &Observation, to: &Observation, path: &str| {
        let changes = Comparison::new(&from.fields, &to.fields);
        output::history(&address, Some(Path::new(path)), from, to, &changes)
    };
    let mut from = observe(true, true);
    let mut to = observe(false, false);
    let next = hint(&from, &to, "config dir/file").unwrap();
    assert_eq!(
        next.command(),
        "rocketmq-rs ls ops --on prod:group/orders --context-file 'config dir/file'"
    );
    assert_eq!(serde_json::to_value(next).unwrap()["effect"], "read");
    assert!(hint(&from, &to, "bad\nfile").is_none());
    assert!(hint(&from, &observe(true, false), "file").is_none());
    assert!(hint(&observe(false, true), &to, "file").is_none());
    assert!(hint(&observe(true, false), &observe(false, true), "file").is_none());
    to.truncated = true;
    assert!(hint(&from, &to, "file").is_none());
    to.truncated = false;
    from.identity.context = Some("other".into());
    assert!(hint(&from, &to, "file").is_none());
    from.identity.context = Some("prod".into());
    from.masters.insert("a".into(), "127.0.0.1:20911".into());
    assert!(hint(&from, &to, "file").is_none());
    let mut row = Record::new("group/orders").broker("a");
    row.set("consume_enabled", false);
    row.set("lag", Cell::Unknown);
    to.fields = Fields::from_rows(vec![row]);
    assert!(hint(&observe(true, true), &to, "file").is_none());
}
