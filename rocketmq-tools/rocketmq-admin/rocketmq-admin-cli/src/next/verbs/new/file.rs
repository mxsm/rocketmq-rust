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

//! Read the complete creation list at the process boundary. Only addresses
//! and field assignments come from the file. Execution controls stay on argv.

use std::collections::BTreeSet;
use std::fmt;
use std::fs::File;
use std::path::Path;

use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::next::Address;
use crate::next::address::Object;
use crate::next::reads::Error;

const MAX_BYTES: usize = 1024 * 1024;
const MAX_ROWS: usize = 64;
// A subscription group has the largest set of writable basic fields.
const MAX_FIELDS: usize = 11;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Row {
    #[serde(deserialize_with = "target")]
    pub(super) address: Address,
    #[serde(default, deserialize_with = "source")]
    pub(super) like: Option<Address>,
    #[serde(default, deserialize_with = "fields")]
    pub(super) fields: Vec<String>,
}

fn target<'de, D: Deserializer<'de>>(d: D) -> Result<Address, D::Error> {
    let address = String::deserialize(d)?.parse::<Address>().map_err(D::Error::custom)?;
    if address.has_facet() || !matches!(address.object(), Object::Topic(_) | Object::Group(_)) {
        return Err(D::Error::custom("expected a Topic or group address"));
    }
    Ok(address)
}

fn source<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Address>, D::Error> {
    target(d).map(Some)
}

// Reject composite values before expanding nested YAML aliases. Convert
// scalars back to the same representation as a command-line assignment.
struct Scalar(String);

impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Value;
        impl Visitor<'_> for Value {
            type Value = Scalar;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, boolean or integer")
            }

            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Scalar, E> {
                if s.is_empty() || s.len() > 64 || s.contains(char::is_whitespace) || s.contains('=') {
                    return Err(E::custom("invalid field value"));
                }
                Ok(Scalar(s.to_owned()))
            }

            fn visit_bool<E>(self, value: bool) -> Result<Scalar, E> {
                Ok(Scalar(value.to_string()))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Scalar, E> {
                Ok(Scalar(value.to_string()))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Scalar, E> {
                Ok(Scalar(value.to_string()))
            }
        }
        d.deserialize_any(Value)
    }
}

fn fields<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    struct Fields;
    impl<'de> Visitor<'de> for Fields {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a map of distinct basic fields")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut keys = BTreeSet::new();
            let mut assignments = Vec::new();
            while let Some(key) = map.next_key::<String>()? {
                if keys.len() >= MAX_FIELDS
                    || key.is_empty()
                    || key.len() > 64
                    || key.starts_with('-')
                    || !key.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
                    || !keys.insert(key.clone())
                {
                    return Err(M::Error::custom("invalid or repeated field"));
                }
                let Scalar(value) = map.next_value()?;
                assignments.push(format!("{key}={value}"));
            }
            Ok(assignments)
        }
    }
    d.deserialize_any(Fields)
}

fn parse(text: &str) -> Result<Vec<Row>, Error> {
    struct Rows;
    impl<'de> Visitor<'de> for Rows {
        type Value = Vec<Row>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a list of Topic or group definitions")
        }

        fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
            let mut seen = BTreeSet::new();
            let mut rows = Vec::new();
            while let Some(row) = seq.next_element::<Row>()? {
                // The whole list shares one target context. An explicit
                // environment prefix cannot make a second creation distinct.
                if rows.len() >= MAX_ROWS || !seen.insert(row.address.object().to_string()) {
                    return Err(S::Error::custom("too many or repeated targets"));
                }
                rows.push(row);
            }
            if rows.is_empty() {
                return Err(S::Error::custom("empty list"));
            }
            Ok(rows)
        }
    }
    serde_yaml::Deserializer::from_str(text)
        .deserialize_seq(Rows)
        .map_err(|_| Error::Usage("Use a YAML list of 1 to 64 unique addresses with optional like and fields."))
}

fn read(path: &Path) -> std::io::Result<String> {
    if !path.symlink_metadata()?.is_file() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    #[cfg(unix)]
    let file = {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        File::from(open(path, flags, Mode::empty())?)
    };
    #[cfg(not(unix))]
    let file = File::open(path)?;
    crate::private_file::read_limited(file, MAX_BYTES)
}

pub(super) fn load(path: &Path) -> Result<Vec<Row>, Error> {
    let text = read(path).map_err(|_| Error::Usage("Use a regular UTF-8 creation file no larger than 1 MiB."))?;
    parse(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yaml_and_json_use_the_same_addresses_and_field_syntax_as_argv() {
        let rows = parse(
            "- address: prod:topic/Orders\n  like: test:topic/Seed\n  fields: {perm: 4, order: false, message-type: fifo}\n\
             - address: group/Inventory\n  fields: {retry-max-times: -1, broker-id: 18446744073709551615}",
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].address.to_string(), "prod:topic/Orders");
        assert_eq!(rows[0].like.as_ref().unwrap().to_string(), "test:topic/Seed");
        assert_eq!(rows[0].fields, ["perm=4", "order=false", "message-type=fifo"]);
        assert_eq!(rows[1].fields, ["retry-max-times=-1", "broker-id=18446744073709551615"]);
        let json = parse(r#"[{"address":"group/Inventory"}]"#).unwrap();
        assert_eq!(json[0].address, rows[1].address);
        assert!(json[0].like.is_none() && json[0].fields.is_empty());
    }

    #[test]
    fn rejects_ambiguous_or_unexpected_entries_before_planning() {
        for input in [
            "",
            "[]",
            "address: topic/A",
            "- address: topic/A\n---\n- address: topic/B",
            "- address: topic/A\n- address: prod:topic/A",
            "- {address: topic/A, address: topic/B}",
            "- {address: topic/A, fields: {perm: 4, perm: 6}}",
            "- {address: topic/A, fields: {'perm=4': 6}}",
            "- {address: topic/A, apply: true}",
            "- {address: topic/A, like: {address: topic/B}}",
            "- {address: topic/A, fields: {perm: [4]}}",
            "- {address: topic/A, fields: {perm: {target: 6}}}",
            "- {address: topic/A, fields: {perm: 4.0}}",
            "- {address: topic/A, fields: {perm: null}}",
            "- {address: group/A, fields: null}",
            "- address: broker/master",
            "- address: topic/A/stats",
        ] {
            assert!(parse(input).is_err(), "{input}");
        }
    }

    #[test]
    fn accepts_the_row_limit_and_rejects_one_more() {
        let mut input: String = (0..MAX_ROWS).map(|i| format!("- address: topic/T{i}\n")).collect();
        assert_eq!(parse(&input).unwrap().len(), MAX_ROWS);
        input.push_str("- address: topic/Extra\n");
        assert!(parse(&input).is_err());
    }

    #[test]
    fn file_access_is_bounded_and_diagnostics_omit_the_path_and_contents() {
        let path = std::env::temp_dir().join(format!("new-input-{}", uuid::Uuid::new_v4()));
        let bad = "- address: topic/SecretField\n  unexpected: true";
        std::fs::write(&path, bad).unwrap();
        let err = load(&path).err().unwrap().to_string();
        assert!(!err.contains("SecretField") && !err.contains("new-input-"));
        let mut input = b"- address: topic/Orders\n#".to_vec();
        input.resize(MAX_BYTES, b'x');
        std::fs::write(&path, &input).unwrap();
        assert_eq!(load(&path).unwrap().len(), 1);
        input.push(b'x');
        std::fs::write(&path, input).unwrap();
        assert!(load(&path).is_err());
        std::fs::remove_file(&path).unwrap();
        assert!(load(&std::env::temp_dir()).is_err());
        assert!(!load(&path).err().unwrap().to_string().contains("new-input-"));
    }
}
