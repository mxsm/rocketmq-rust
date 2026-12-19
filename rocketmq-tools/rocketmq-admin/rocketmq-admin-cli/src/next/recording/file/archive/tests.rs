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

use std::fs;
use std::path::PathBuf;

use rocketmq_admin_core::core::consumer::ConsumerQueryAdmin;
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::next::recording::file::Writer;
use crate::next::recording::time::Moment;

const FIRST: i64 = 1_800_000_000_000;

struct Home(PathBuf);

impl Drop for Home {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn header() -> Header {
    Header {
        format: "v1".into(),
        cli_version: "1.2.0".into(),
        environment: Some("east".into()),
        cluster: "East".into(),
        interval_ms: 10_000,
        targets: vec!["east:group/orders".into()],
        message_group: None,
        masters: [("broker-a".into(), "127.0.0.1:10911".into())].into(),
    }
}

fn round(t: i64, name: &str) -> Sample {
    Sample {
        t,
        rpc_calls: 1,
        skipped: 0,
        calls: vec![json!({
            "q":"cluster_consumer_inventory","t":t+5,"ms":0,"req":{"cluster":"East"},
            "verb":"ls","kind":"groups","target":0,"ok":{"groups":[name],"topics":[]}
        })],
    }
}

#[tokio::test]
async fn index_selects_by_call_time_but_uses_the_round_clock_across_segments() {
    let home = Home(std::env::temp_dir().join(format!("rmq-archive-{}", Uuid::new_v4())));
    let mut writer = Writer::open(&home.0, header(), 7_200_000, 1 << 20).unwrap();
    writer.append(round(FIRST, "one")).unwrap();
    writer.append(round(FIRST + 10_000, "two")).unwrap();
    writer.append(round(FIRST + 600_000, "three")).unwrap();
    let mut archive = Archive::open(&home.0).unwrap();
    // A new complete sample arriving after the scan cannot change the view.
    writer.append(round(FIRST + 610_000, "future")).unwrap();
    for (time, expected, t) in [
        (Moment::Latest, "three", FIRST + 600_000),
        (Moment::parse("-10m").unwrap(), "one", FIRST),
        (Moment::Absolute(FIRST + 10_004), "one", FIRST),
        (Moment::Absolute(FIRST + 10_005), "two", FIRST + 10_000),
    ] {
        let (_, mut reads) = archive.at(&time).unwrap();
        assert_eq!(reads.scope(10).unwrap().now_millis, t);
        let reply = reads.cluster_consumer_inventory("East").await.unwrap();
        assert!(reply.groups.contains(expected));
    }
    let (_, reads) = archive.at(&Moment::Absolute(FIRST + 50_000)).unwrap();
    assert_eq!(reads.scope(10).err().unwrap().code(), 70);
    drop(writer);
}

#[test]
fn reject_untrusted_header_text_before_constructing_output() {
    let mut data = header();
    assert!(validate_identity(&data).is_ok());
    data.cluster = "East\nInjected".into();
    assert!(validate_identity(&data).is_err());
    data = header();
    data.environment = Some("malformed:context".into());
    assert!(validate_identity(&data).is_err());
    data = header();
    data.targets[0] = "other:group/orders".into();
    assert!(validate_identity(&data).is_err());
    data = header();
    data.masters.insert("broker-b".into(), "user@host:10911".into());
    assert!(validate_identity(&data).is_err());
}
