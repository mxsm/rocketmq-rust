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

use std::env;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use rocketmq_model::common::mix_all;
use tracing::warn;

const INSTANCE_PREFIX: &str = "MQ_INST_";
static LEGACY_PROPERTY_WARNING_EMITTED: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NameServerAddressSource {
    JavaProperty,
    LegacyRustProperty,
    Environment,
}

fn is_word_char(value: char) -> bool {
    value.is_ascii_alphanumeric() || value == '_'
}

pub struct NameServerAddressUtils;

impl NameServerAddressUtils {
    pub fn get_name_server_addresses() -> Option<String> {
        let java_property = env::var(mix_all::NAMESRV_ADDR_PROPERTY).ok();
        let legacy_property = env::var(mix_all::LEGACY_NAMESRV_ADDR_PROPERTY).ok();
        let environment = env::var(mix_all::NAMESRV_ADDR_ENV).ok();
        let selected = Self::select_name_server_address(
            java_property.as_deref(),
            legacy_property.as_deref(),
            environment.as_deref(),
        );
        if matches!(selected, Some((_, NameServerAddressSource::LegacyRustProperty)))
            && !LEGACY_PROPERTY_WARNING_EMITTED.swap(true, Ordering::AcqRel)
        {
            warn!(
                key = mix_all::LEGACY_NAMESRV_ADDR_PROPERTY,
                replacement = mix_all::NAMESRV_ADDR_PROPERTY,
                "legacy NameServer address property is deprecated"
            );
        }
        selected.map(|(value, _)| value.to_owned())
    }

    fn select_name_server_address<'a>(
        java_property: Option<&'a str>,
        legacy_property: Option<&'a str>,
        environment: Option<&'a str>,
    ) -> Option<(&'a str, NameServerAddressSource)> {
        java_property
            .map(|value| (value, NameServerAddressSource::JavaProperty))
            .or_else(|| legacy_property.map(|value| (value, NameServerAddressSource::LegacyRustProperty)))
            .or_else(|| environment.map(|value| (value, NameServerAddressSource::Environment)))
    }

    pub fn is_name_srv_endpoint(name_srv_addr: &str) -> bool {
        name_srv_addr.starts_with("http://")
    }

    pub fn validate_instance_endpoint(endpoint: &str) -> bool {
        if let Some(index) = endpoint.find("://") {
            let scheme = &endpoint[..index];
            if !scheme.is_empty()
                && scheme.chars().all(is_word_char)
                && Self::matches_instance_endpoint(&endpoint[index + 3..])
            {
                return true;
            }
        }
        Self::matches_instance_endpoint(endpoint)
    }

    fn matches_instance_endpoint(endpoint: &str) -> bool {
        let Some(instance_part) = endpoint.strip_prefix(INSTANCE_PREFIX) else {
            return false;
        };
        let Some(dot_index) = instance_part.find('.') else {
            return false;
        };
        let word_prefix = &instance_part[..dot_index];
        if !word_prefix.chars().all(is_word_char) {
            return false;
        }
        word_prefix
            .char_indices()
            .any(|(index, value)| value == '_' && index > 0 && index + 1 < word_prefix.len())
    }

    pub fn parse_instance_id_from_endpoint(endpoint: &str) -> Option<String> {
        if endpoint.is_empty() {
            None
        } else {
            let start = endpoint.rfind('/').map_or(0, |index| index + 1);
            let dot_pos = endpoint.find('.')?;
            endpoint.get(start..dot_pos).map(str::to_owned)
        }
    }

    pub fn get_name_srv_addr_from_namesrv_endpoint(name_srv_endpoint: &str) -> Option<String> {
        if name_srv_endpoint.is_empty() {
            None
        } else {
            let start = name_srv_endpoint.rfind('/').map_or(0, |index| index + 1);
            Some(name_srv_endpoint[start..].to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_instance_endpoint_matches_java_prefix_shape() {
        assert!(NameServerAddressUtils::validate_instance_endpoint(
            "MQ_INST_abc_def.example.com"
        ));
        assert!(NameServerAddressUtils::validate_instance_endpoint(
            "http://MQ_INST_abc_def.example.com"
        ));
        assert!(NameServerAddressUtils::validate_instance_endpoint(
            "ons://MQ_INST_abc_def.example.com"
        ));
        assert!(!NameServerAddressUtils::validate_instance_endpoint("MQ_INST_abc_def"));
        assert!(!NameServerAddressUtils::validate_instance_endpoint(
            "ons://MQ_INST_abc_def"
        ));
        assert!(!NameServerAddressUtils::validate_instance_endpoint(
            "MQ_INST_abc_def-extra.example.com"
        ));
        assert!(!NameServerAddressUtils::validate_instance_endpoint("http://invalid"));
        assert!(!NameServerAddressUtils::validate_instance_endpoint(
            "http://MQ_INST_abc_"
        ));
        assert!(!NameServerAddressUtils::validate_instance_endpoint(
            "bad-scheme://MQ_INST_abc_def.example.com"
        ));
    }

    #[test]
    fn parse_instance_id_keeps_first_char_when_endpoint_has_no_slash() {
        assert_eq!(
            NameServerAddressUtils::parse_instance_id_from_endpoint("MQ_INST_abc_def.example.com").as_deref(),
            Some("MQ_INST_abc_def")
        );
        assert_eq!(
            NameServerAddressUtils::parse_instance_id_from_endpoint("http://MQ_INST_abc_def.example.com").as_deref(),
            Some("MQ_INST_abc_def")
        );
        assert_eq!(
            NameServerAddressUtils::parse_instance_id_from_endpoint("MQ_INST_abc_def"),
            None
        );
        assert_eq!(NameServerAddressUtils::parse_instance_id_from_endpoint(""), None);
    }

    #[test]
    fn parse_instance_id_from_endpoint_returns_none_instead_of_panicking_when_last_slash_is_after_first_dot() {
        assert_eq!(
            NameServerAddressUtils::parse_instance_id_from_endpoint("http://example.com/MQ_INST_abc_def"),
            None
        );
        assert_eq!(
            NameServerAddressUtils::parse_instance_id_from_endpoint("http://example.com/"),
            None
        );
    }

    #[test]
    fn get_name_srv_addr_keeps_first_char_when_endpoint_has_no_slash() {
        assert_eq!(
            NameServerAddressUtils::get_name_srv_addr_from_namesrv_endpoint("127.0.0.1:9876").as_deref(),
            Some("127.0.0.1:9876")
        );
        assert_eq!(
            NameServerAddressUtils::get_name_srv_addr_from_namesrv_endpoint("http://127.0.0.1:9876").as_deref(),
            Some("127.0.0.1:9876")
        );
        assert_eq!(
            NameServerAddressUtils::get_name_srv_addr_from_namesrv_endpoint(""),
            None
        );
    }

    #[test]
    fn name_server_endpoint_detection_matches_java_http_endpoint_prefix() {
        assert!(NameServerAddressUtils::is_name_srv_endpoint("http://127.0.0.1:9876"));
        assert!(!NameServerAddressUtils::is_name_srv_endpoint("127.0.0.1:9876"));
        assert!(!NameServerAddressUtils::is_name_srv_endpoint("https://127.0.0.1:9876"));
    }

    #[test]
    fn address_source_priority_matches_java_and_preserves_legacy_rust_key() {
        assert_eq!(
            NameServerAddressUtils::select_name_server_address(Some("java"), Some("legacy"), Some("env")),
            Some(("java", NameServerAddressSource::JavaProperty))
        );
        assert_eq!(
            NameServerAddressUtils::select_name_server_address(None, Some("legacy"), Some("env")),
            Some(("legacy", NameServerAddressSource::LegacyRustProperty))
        );
        assert_eq!(
            NameServerAddressUtils::select_name_server_address(None, None, Some("env")),
            Some(("env", NameServerAddressSource::Environment))
        );
    }
}
