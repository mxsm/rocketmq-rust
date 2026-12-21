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
use std::io::Cursor;
use std::path::PathBuf;

use serde_json::json;
use uuid::Uuid;

use super::*;

struct Home(PathBuf);
impl Home {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("rmq-record-{}", Uuid::new_v4())))
    }

    fn segments(&self) -> Vec<PathBuf> {
        let mut paths = fs::read_dir(&self.0)
            .unwrap()
            .map(|f| f.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "jsonl"))
            .collect::<Vec<_>>();
        paths.sort();
        paths
    }

    fn writer(&self, keep_ms: u64, bytes: u64) -> Writer {
        Writer::open(&self.0, header(), keep_ms, bytes).unwrap()
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        if self.0.exists() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn header() -> Header {
    Header {
        format: "v1".to_string(),
        cli_version: env!("CARGO_PKG_VERSION").to_owned(),
        environment: Some("east".to_owned()),
        cluster: "East".to_string(),
        interval_ms: 10_000,
        targets: vec!["east:group/service".to_owned()],
        message_group: None,
        masters: [("a".to_owned(), "127.0.0.1:10911".to_owned())].into(),
    }
}

#[test]
fn a_message_group_identifies_a_recording_series_and_requires_a_message() {
    let mut original = header();
    assert!(serde_json::to_value(&original).unwrap().get("message_group").is_none());
    original.message_group = Some("orders".into());
    assert!(original.validate().is_err());
    original.targets.push("east:msg/Orders@a:0#42".into());
    original.validate().unwrap();
    let encoded = serde_json::to_value(&original).unwrap();
    assert_eq!(encoded["message_group"], "orders");
    let mut other: Header = serde_json::from_value(encoded).unwrap();
    assert!(original.continued_by(&other));
    other.message_group = Some("other".into());
    assert!(!original.continued_by(&other));
    other.message_group = None;
    other.validate().unwrap();
    assert!(!original.continued_by(&other));
    other.message_group = Some("group/orders".into());
    assert!(other.validate().is_err());
}

#[test]
fn a_restart_may_follow_a_moved_master_but_not_an_unrelated_cluster() {
    let mut old = header();
    let mut new = header();
    new.masters.insert("a".into(), "127.0.0.1:20911".into());
    assert!(old.continued_by(&new));
    // "DefaultCluster" names many clusters. One shared master links them.
    for h in [&mut old, &mut new] {
        h.environment = None;
        h.targets = vec!["group/service".into()];
    }
    assert!(!old.continued_by(&new));
    for h in [&mut old, &mut new] {
        h.masters.insert("b".into(), "127.0.0.1:10912".into());
    }
    assert!(old.continued_by(&new));

    let home = Home::new();
    home.writer(7_200_000, MIB).append(sample(START)).unwrap();
    let mut moved = header();
    moved.masters.insert("a".into(), "127.0.0.1:20911".into());
    let mut writer = Writer::open(&home.0, moved, 7_200_000, MIB).unwrap();
    writer.append(sample(START + 10_000)).unwrap();
    assert_eq!(home.segments().len(), 2);
}

const START: i64 = 1_800_000_000_000;
const MIB: u64 = 1 << 20;

fn sample(t: i64) -> Sample {
    Sample {
        t,
        rpc_calls: 2,
        skipped: 1,
        calls: vec![json!({
            "q":"cluster_consumer_inventory","req":{"cluster":"East"},"t":t,"ms":4,"verb":"ls","kind":"groups","target":0,
            "ok":{"groups":["service"],"topics":["Orders"]}
        })],
    }
}

fn read_all(bytes: &[u8]) -> Result<Vec<Sample>, Error> {
    let mut seen = Vec::new();
    read_segment(Cursor::new(bytes), |h, round| {
        assert_eq!(h, &header());
        seen.push(round);
        Ok(())
    })?;
    Ok(seen)
}

#[test]
fn v1_segment_from_an_earlier_cli_keeps_its_target_and_observation_clock() {
    // Handwritten so changes to the encoder cannot silently update both sides.
    const V1: &str = concat!(
        r#"{"format":"v1","cli_version":"1.2.0","environment":"east","cluster":"East","interval_ms":10000,"#,
        r#""targets":["east:group/service"],"masters":{"a":"127.0.0.1:10911"}}"#,
        "\n",
        r#"{"t":1800000000000,"calls":1,"rpc_calls":2,"skipped":1}"#,
        "\n",
        r#"{"q":"cluster_consumer_inventory","req":{"cluster":"East"},"t":1800000000004,"ms":4,"#,
        r#""verb":"ls","kind":"groups","target":0,"ok":{"groups":["service"],"topics":["Orders"]}}"#,
        "\n",
    );
    let mut seen = 0;
    let found = read_segment(V1.as_bytes(), |_, round| {
        seen += 1;
        assert_eq!((round.t, round.rpc_calls, round.skipped), (START, 2, 1));
        assert_eq!(round.calls[0]["t"], START + 4);
        assert_eq!(round.calls[0]["ok"]["groups"][0], "service");
        Ok(())
    })
    .unwrap()
    .unwrap();
    assert_eq!(seen, 1);
    assert_eq!(found.targets, header().targets);
    for bad in ["null", "-1", "1", "1.5"] {
        let invalid = V1.replace(r#""target":0"#, &format!(r#""target":{bad}"#));
        assert!(read_segment(invalid.as_bytes(), |_, _| Ok(())).is_err());
    }
}

#[test]
fn utc_segments_rotate_after_ten_minutes_and_only_expire_as_a_whole() {
    let home = Home::new();
    let mut writer = home.writer(1_200_000, MIB);
    let first = writer.append(sample(START)).unwrap();
    let path = home.segments().pop().unwrap();
    assert_eq!(path.file_name().unwrap(), "20270115T080000.000Z.jsonl");
    assert_eq!(first, fs::metadata(&path).unwrap().len());
    writer.append(sample(START + 599_999)).unwrap();
    assert_eq!(home.segments().len(), 1);
    writer.append(sample(START + 600_000)).unwrap();
    assert_eq!(home.segments().len(), 2);
    let contents = fs::read(&path).unwrap();
    let rounds = read_all(&contents).unwrap();
    assert_eq!(rounds.len(), 2);
    assert_eq!(rounds[1].skipped, 1);
    assert_eq!(rounds[1].rpc_calls, 2);
    assert_eq!(rounds[1].calls, sample(START + 599_999).calls);
    writer.append(sample(START + 1_200_001)).unwrap();
    assert!(path.exists());
    writer.append(sample(START + 1_800_000)).unwrap();
    assert!(!path.exists());
    assert_eq!(home.segments().len(), 2);
}

#[test]
fn a_tight_size_limit_evicts_oldest_segments_but_keeps_the_last_usable_sample() {
    let home = Home::new();
    let n = home.writer(7_200_000, MIB).append(sample(START)).unwrap();
    let mut next = home.writer(7_200_000, n);
    next.append(sample(START + 1)).unwrap();
    let mut large = sample(START + 2);
    large.calls[0]["ok"]["groups"] = json!(["x".repeat(4096)]);
    assert!(next.append(large).is_err());
    let files = home.segments();
    assert_eq!(files.len(), 1);
    assert_eq!(read_all(&fs::read(&files[0]).unwrap()).unwrap()[0].t, START + 1);
    next.append(sample(START + 3)).unwrap();
    assert_eq!(home.segments().len(), 1);
    assert!(fs::metadata(&home.segments()[0]).unwrap().len() <= n);
}

#[test]
fn incomplete_last_line_or_round_is_ignored_but_corrupt_complete_lines_fail() {
    let home = Home::new();
    let mut writer = home.writer(7_200_000, MIB);
    writer.append(sample(START)).unwrap();
    let mut second = sample(START + 10000);
    second.calls.push(second.calls[0].clone());
    writer.append(second).unwrap();
    drop(writer);
    let path = home.segments().pop().unwrap();
    let mut data = fs::read(&path).unwrap();
    assert_eq!(read_all(&data).unwrap().len(), 2);
    data.truncate(data.len() - 6);
    let seen = read_all(&data).unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].t, START);
    fs::write(&path, &data).unwrap();
    home.writer(7_200_000, MIB).append(sample(START + 20_000)).unwrap();
    assert_eq!(home.segments().len(), 2);
    data.push(b'\n');
    assert!(read_all(&data).is_err());
}

#[test]
fn sensitive_fields_never_reach_the_private_segment_or_estimate() {
    let home = Home::new();
    let mut round = sample(START);
    round.calls[0]["req"]["credentials"] = json!({"secretKey":"secret-marker"});
    round.calls[0]["ok"]["body"] = json!("body-marker");
    round.calls[0]["ok"]["properties"] = json!({"private":"property-marker"});
    round.calls[0]["ok"]["accessKey"] = json!("access-marker");
    let n = home.writer(7_200_000, MIB).append(round).unwrap();
    let path = home.segments().pop().unwrap();
    let bytes = fs::read_to_string(&path).unwrap();
    assert_eq!(bytes.len() as u64, n);
    assert!(!bytes.contains("-marker"));
    assert!(bytes.contains("Orders"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(&home.0).unwrap().permissions().mode() & 0o777, 0o700);
        assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o600);
    }
}

#[test]
fn retention_never_adopts_a_different_target_or_deletes_unrelated_files() {
    let home = Home::new();
    home.writer(1000, MIB).append(sample(START)).unwrap();
    let path = home.segments().pop().unwrap();
    let sentinel = home.0.join("other.txt");
    fs::write(&sentinel, b"unrelated").unwrap();
    let mut other = header();
    other.cluster = "Other".to_owned();
    assert!(Writer::open(&home.0, other, 1000, MIB).is_err());
    assert!(path.exists());
    assert_eq!(fs::read(sentinel).unwrap(), b"unrelated");
}
