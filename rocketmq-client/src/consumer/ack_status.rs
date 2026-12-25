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

use std::fmt::Display;

use cheetah_string::CheetahString;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AckStatus {
    #[default]
    Ok, //ack success
    NotExist, // msg not exist
}

impl AckStatus {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "OK" => Some(Self::Ok),
            "NO_EXIST" => Some(Self::NotExist),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "OK",
            Self::NotExist => "NO_EXIST",
        }
    }

    pub fn from_i32(value: i32) -> Option<Self> {
        match value {
            0 => Some(AckStatus::Ok),
            1 => Some(AckStatus::NotExist),
            _ => None,
        }
    }

    pub fn to_i32(self) -> i32 {
        match self {
            AckStatus::Ok => 0,
            AckStatus::NotExist => 1,
        }
    }
}

impl Display for AckStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<String> for AckStatus {
    fn from(s: String) -> Self {
        Self::from(s.as_str())
    }
}

impl From<&str> for AckStatus {
    fn from(s: &str) -> Self {
        Self::from_name(s).unwrap_or_default()
    }
}

impl From<AckStatus> for String {
    fn from(status: AckStatus) -> Self {
        status.as_str().to_owned()
    }
}

impl From<AckStatus> for i32 {
    fn from(status: AckStatus) -> Self {
        status.to_i32()
    }
}

impl From<i32> for AckStatus {
    fn from(value: i32) -> Self {
        Self::from_i32(value).unwrap_or_default()
    }
}

impl From<CheetahString> for AckStatus {
    fn from(s: CheetahString) -> Self {
        Self::from(s.as_str())
    }
}

impl Serialize for AckStatus {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for AckStatus {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::from_name(&s).ok_or_else(|| serde::de::Error::custom("unknown value"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_codes_and_names_agree_across_conversions() {
        for (status, code, name) in [(AckStatus::Ok, 0, "OK"), (AckStatus::NotExist, 1, "NO_EXIST")] {
            assert_eq!(AckStatus::from_i32(code), Some(status));
            assert_eq!(AckStatus::from(code), status);
            assert_eq!(status.to_i32(), code);
            assert_eq!(i32::from(status), code);

            assert_eq!(AckStatus::from(name), status);
            assert_eq!(AckStatus::from(name.to_owned()), status);
            assert_eq!(AckStatus::from(CheetahString::from(name)), status);
            assert_eq!(status.to_string(), name);
            assert_eq!(String::from(status), name);

            let json = format!(r#""{name}""#);
            assert_eq!(serde_json::to_string(&status).unwrap(), json);
            assert_eq!(serde_json::from_str::<AckStatus>(&json).unwrap(), status);
        }
    }

    #[test]
    fn unknown_values_distinguish_fallible_and_defaulting_conversions() {
        assert_eq!(AckStatus::from_i32(2), None);
        assert!(serde_json::from_str::<AckStatus>(r#""UNKNOWN""#).is_err());

        assert_eq!(AckStatus::from(2), AckStatus::Ok);
        assert_eq!(AckStatus::from("UNKNOWN"), AckStatus::Ok);
        assert_eq!(AckStatus::from("UNKNOWN".to_owned()), AckStatus::Ok);
        assert_eq!(AckStatus::from(CheetahString::from("UNKNOWN")), AckStatus::Ok);
    }
}
