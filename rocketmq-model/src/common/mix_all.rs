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

use cheetah_string::CheetahBuilder;
use cheetah_string::CheetahString;
use std::collections::HashMap;
use std::env;
use std::sync::LazyLock;

pub const ROCKETMQ_HOME_ENV: &str = "ROCKETMQ_HOME";
pub const ROCKETMQ_HOME_PROPERTY: &str = "rocketmq.home.dir";
pub const NAMESRV_ADDR_ENV: &str = "NAMESRV_ADDR";
pub const NAMESRV_ADDR_PROPERTY: &str = "rocketmq.namesrv.addr";
pub const LEGACY_NAMESRV_ADDR_PROPERTY: &str = "rocketmq.rocketmq-namesrv.addr";
pub const MESSAGE_COMPRESS_TYPE: &str = "rocketmq.message.compressType";
pub const MESSAGE_COMPRESS_LEVEL: &str = "rocketmq.message.compressLevel";
pub const DEFAULT_NAMESRV_ADDR_LOOKUP: &str = "jmenv.tbsite.net";
pub const WS_DOMAIN_NAME: &str = "rocketmq.rocketmq-namesrv.domain";
pub const DEFAULT_PRODUCER_GROUP: &str = "DEFAULT_PRODUCER";
pub const DEFAULT_CONSUMER_GROUP: &str = "DEFAULT_CONSUMER";
pub const TOOLS_CONSUMER_GROUP: &str = "TOOLS_CONSUMER";
pub const SCHEDULE_CONSUMER_GROUP: &str = "SCHEDULE_CONSUMER";
pub const FILTERSRV_CONSUMER_GROUP: &str = "FILTERSRV_CONSUMER";
pub const MONITOR_CONSUMER_GROUP: &str = "__MONITOR_CONSUMER";
pub const CLIENT_INNER_PRODUCER_GROUP: &str = "CLIENT_INNER_PRODUCER";
pub const SELF_TEST_PRODUCER_GROUP: &str = "SELF_TEST_P_GROUP";
pub const SELF_TEST_CONSUMER_GROUP: &str = "SELF_TEST_C_GROUP";
pub const ONS_HTTP_PROXY_GROUP: &str = "CID_ONS-HTTP-PROXY";
pub const CID_ONSAPI_PERMISSION_GROUP: &str = "CID_ONSAPI_PERMISSION";
pub const CID_ONSAPI_OWNER_GROUP: &str = "CID_ONSAPI_OWNER";
pub const CID_ONSAPI_PULL_GROUP: &str = "CID_ONSAPI_PULL";
pub const CID_RMQ_SYS_PREFIX: &str = "CID_RMQ_SYS_";
pub const IS_SUPPORT_HEART_BEAT_V2: &str = "IS_SUPPORT_HEART_BEAT_V2";
pub const IS_SUB_CHANGE: &str = "IS_SUB_CHANGE";
pub const DEFAULT_CHARSET: &str = "UTF-8";
pub const MASTER_ID: u64 = 0;
pub const FIRST_SLAVE_ID: u64 = 1;
pub const FIRST_BROKER_CONTROLLER_ID: u64 = 1;
pub const UNIT_PRE_SIZE_FOR_MSG: i32 = 28;
pub const ALL_ACK_IN_SYNC_STATE_SET: i32 = -1;
pub const RETRY_GROUP_TOPIC_PREFIX: &str = "%RETRY%";
pub const DLQ_GROUP_TOPIC_PREFIX: &str = "%DLQ%";
pub const REPLY_TOPIC_POSTFIX: &str = "REPLY_TOPIC";
pub const UNIQUE_MSG_QUERY_FLAG: &str = "_UNIQUE_KEY_QUERY";
pub const DEFAULT_TRACE_REGION_ID: &str = "DefaultRegion";
pub const CONSUME_CONTEXT_TYPE: &str = "ConsumeContextType";
pub const CID_SYS_RMQ_TRANS: &str = "CID_RMQ_SYS_TRANS";
pub const ACL_CONF_TOOLS_FILE: &str = "/conf/tools.yml";
pub const REPLY_MESSAGE_FLAG: &str = "reply";
pub const LMQ_PREFIX: &str = "%LMQ%";
pub const LMQ_QUEUE_ID: u64 = 0;
pub const MULTI_DISPATCH_QUEUE_SPLITTER: &str = ",";
pub const REQ_T: &str = "ReqT";
pub const ROCKETMQ_ZONE_ENV: &str = "ROCKETMQ_ZONE";
pub const ROCKETMQ_ZONE_PROPERTY: &str = "rocketmq.zone";
pub const ROCKETMQ_ZONE_MODE_ENV: &str = "ROCKETMQ_ZONE_MODE";
pub const ROCKETMQ_ZONE_MODE_PROPERTY: &str = "rocketmq.zone.mode";
pub const ZONE_NAME: &str = "__ZONE_NAME";
pub const ZONE_MODE: &str = "__ZONE_MODE";
pub const LOGICAL_QUEUE_MOCK_BROKER_PREFIX: &str = "__syslo__";
pub const METADATA_SCOPE_GLOBAL: &str = "__global__";
pub const LOGICAL_QUEUE_MOCK_BROKER_NAME_NOT_EXIST: &str = "__syslo__none__";
pub const RPC_REQUEST_HEADER_NAMESPACED_FIELD: &str = "nsd";
pub const RPC_REQUEST_HEADER_NAMESPACE_FIELD: &str = "ns";
pub static MULTI_PATH_SPLITTER: LazyLock<String> =
    LazyLock::new(|| env::var("rocketmq.broker.multiPathSplitter").unwrap_or_else(|_| ",".to_string()));

pub fn is_sys_consumer_group(consumer_group: &str) -> bool {
    consumer_group.starts_with(CID_RMQ_SYS_PREFIX)
}

pub fn is_sys_consumer_group_for_no_cold_read_limit(consumer_group: &str) -> bool {
    if consumer_group == DEFAULT_CONSUMER_GROUP
        || consumer_group == TOOLS_CONSUMER_GROUP
        || consumer_group == SCHEDULE_CONSUMER_GROUP
        || consumer_group == FILTERSRV_CONSUMER_GROUP
        || consumer_group == MONITOR_CONSUMER_GROUP
        || consumer_group == SELF_TEST_CONSUMER_GROUP
        || consumer_group == ONS_HTTP_PROXY_GROUP
        || consumer_group == CID_ONSAPI_PERMISSION_GROUP
        || consumer_group == CID_ONSAPI_OWNER_GROUP
        || consumer_group == CID_ONSAPI_PULL_GROUP
        || consumer_group == CID_SYS_RMQ_TRANS
        || consumer_group.starts_with(CID_RMQ_SYS_PREFIX)
    {
        return true;
    }
    false
}

pub fn get_retry_topic(consumer_group: &str) -> String {
    [RETRY_GROUP_TOPIC_PREFIX, consumer_group].concat()
}

pub fn get_reply_topic(cluster_name: &str) -> String {
    [cluster_name, "_", REPLY_TOPIC_POSTFIX].concat()
}

pub fn get_dlq_topic(consumer_group: &str) -> String {
    [DLQ_GROUP_TOPIC_PREFIX, consumer_group].concat()
}

pub fn is_lmq(lmq_meta_data: Option<&str>) -> bool {
    match lmq_meta_data {
        Some(data) => data.starts_with(LMQ_PREFIX),
        None => false,
    }
}

pub fn get_ws_addr() -> String {
    let ws_domain_name =
        env::var("rocketmq.namesrv.domain").unwrap_or_else(|_| DEFAULT_NAMESRV_ADDR_LOOKUP.to_string());
    let ws_domain_subgroup = env::var("rocketmq.namesrv.domain.subgroup").unwrap_or_else(|_| "nsaddr".to_string());
    let mut ws_addr = format!("http://{ws_domain_name}:8080/rocketmq/{ws_domain_subgroup}");

    if ws_domain_name.contains(':') {
        ws_addr = format!("http://{ws_domain_name}/rocketmq/{ws_domain_subgroup}");
    }

    ws_addr
}

pub fn broker_vip_channel(is_broker_vip_channel: bool, broker_addr: &str) -> CheetahString {
    if is_broker_vip_channel {
        if let Some(split) = broker_addr.rfind(':') {
            let ip = &broker_addr[..split];
            if let Ok(port) = broker_addr[split + 1..].parse::<i32>() {
                let broker_addr_new = format!("{}:{}", ip, port - 2);
                return CheetahString::from_string(broker_addr_new);
            }
        }
    }
    CheetahString::from_slice(broker_addr)
}

pub fn human_readable_byte_count(bytes: i64, si: bool) -> String {
    let (unit, units) = if si {
        (1000, ["kB", "MB", "GB", "TB", "PB", "EB"])
    } else {
        (1024, ["KiB", "MiB", "GiB", "TiB", "PiB", "EiB"])
    };
    if bytes < unit {
        return format!("{bytes} B");
    }
    let bytes = bytes as f64;
    let unit = unit as f64;
    let exp = (bytes.ln() / unit.ln()).floor() as i32;
    let value = bytes / unit.powi(exp);
    // Java rounds decimal ties up. Multiplying by ten can move a value just below a tie onto it.
    let tenths = (value * 10.0).floor();
    let rounded = if value >= (tenths + 0.5) / 10.0 {
        tenths + 1.0
    } else {
        tenths
    };
    format!("{:.1} {}", rounded / 10.0, units[(exp - 1) as usize])
}

pub fn string_to_properties(input: &str) -> Option<HashMap<CheetahString, CheetahString>> {
    let mut properties = HashMap::new();

    for line in input.split(['\r', '\n']) {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            // Skip empty lines or comments
            continue;
        }

        // Preserve raw backslashes and split only at unescaped separators.
        let mut escaped = false;
        let separator = line.find(|ch| {
            let split = !escaped && matches!(ch, '=' | ':' | ' ' | '\t' | '\x0c');
            escaped = ch == '\\' && !escaped;
            split
        });
        let (key, value) = match separator {
            Some(index) => {
                let (key, rest) = line.split_at(index);
                // Java properties allow an optional '=' or ':' after a whitespace separator.
                let rest = rest.trim_start_matches([' ', '\t', '\x0c']);
                (key.trim(), rest.strip_prefix(['=', ':']).unwrap_or(rest).trim())
            }
            None => (line, ""),
        };
        let key = CheetahString::from(key);
        let value = CheetahString::from(value);
        properties.insert(key, value);
    }

    Some(properties)
}

pub fn properties_to_string(properties: &HashMap<CheetahString, CheetahString>) -> CheetahString {
    let mut body = CheetahBuilder::new();
    for (key, value) in properties {
        if !body.is_empty() {
            body.push('\n');
        }
        body.push_str(key.as_str());
        body.push('=');
        body.push_str(value.as_str());
    }
    body.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_count_rounds_half_up_and_distinguishes_si_prefixes() {
        for (bytes, si, expected) in [
            (1023, false, "1023 B"),
            (1024, false, "1.0 KiB"),
            (1279, false, "1.2 KiB"),
            (1280, false, "1.3 KiB"),
            (1281, false, "1.3 KiB"),
            (1_310_720, false, "1.3 MiB"),
            (1000, true, "1.0 kB"),
            (1250, true, "1.3 kB"),
            (1_250_000, true, "1.3 MB"),
            (6_449_999_999_999_999, true, "6.4 PB"),
            (6_450_000_000_000_000, true, "6.5 PB"),
            (i64::MIN, false, "-9223372036854775808 B"),
        ] {
            assert_eq!(human_readable_byte_count(bytes, si), expected, "bytes={bytes}, si={si}");
        }
    }

    #[test]
    fn identifies_sys_consumer_group() {
        assert!(is_sys_consumer_group("CID_RMQ_SYS_SOME_GROUP"));
        assert!(!is_sys_consumer_group("NON_SYS_GROUP"));
    }

    #[test]
    fn identifies_sys_consumer_group_for_no_cold_read_limit() {
        assert!(is_sys_consumer_group_for_no_cold_read_limit("DEFAULT_CONSUMER"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("TOOLS_CONSUMER"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("SCHEDULE_CONSUMER"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("FILTERSRV_CONSUMER"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit(MONITOR_CONSUMER_GROUP));
        assert!(is_sys_consumer_group_for_no_cold_read_limit(SELF_TEST_CONSUMER_GROUP));
        assert!(is_sys_consumer_group_for_no_cold_read_limit(ONS_HTTP_PROXY_GROUP));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("CID_ONSAPI_PERMISSION"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("CID_ONSAPI_OWNER"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("CID_ONSAPI_PULL"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("CID_RMQ_SYS_TRANS"));
        assert!(is_sys_consumer_group_for_no_cold_read_limit("CID_RMQ_SYS_SOME_GROUP"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("MONITOR_CONSUMER"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("SELF_TEST_CONSUMER"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("ONS_HTTP_PROXY_GROUP"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("%RETRY%ORDINARY_GROUP"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("%TRANS%ORDINARY_GROUP"));
        assert!(!is_sys_consumer_group_for_no_cold_read_limit("NON_SYS_GROUP"));
    }

    #[test]
    fn generates_retry_topic_for_consumer_group() {
        let consumer_group = "test_group";
        let expected = format!("{}{}", RETRY_GROUP_TOPIC_PREFIX, consumer_group);
        assert_eq!(get_retry_topic(consumer_group), expected);
    }

    #[test]
    fn generates_retry_topic_for_empty_consumer_group() {
        let consumer_group = "";
        let expected = RETRY_GROUP_TOPIC_PREFIX.to_string();
        assert_eq!(get_retry_topic(consumer_group), expected);
    }

    #[test]
    fn generates_reply_topic_for_cluster_name() {
        let cluster_name = "test_cluster";
        let expected = format!("{}_{}", cluster_name, REPLY_TOPIC_POSTFIX);
        assert_eq!(get_reply_topic(cluster_name), expected);
    }

    #[test]
    fn generates_reply_topic_for_empty_cluster_name() {
        let cluster_name = "";
        let expected = format!("_{}", REPLY_TOPIC_POSTFIX);
        assert_eq!(get_reply_topic(cluster_name), expected);
    }

    #[test]
    fn returns_true_for_lmq_prefixed_metadata() {
        let lmq_meta_data = Some("%LMQ%SpecificInfo");
        assert!(is_lmq(lmq_meta_data));
    }

    #[test]
    fn returns_false_for_non_lmq_prefixed_metadata() {
        let lmq_meta_data = Some("NonLMQSpecificInfo");
        assert!(!is_lmq(lmq_meta_data));
    }
    #[test]
    fn returns_false_for_none_metadata() {
        assert!(!is_lmq(None));
    }

    #[test]
    fn properties_to_string_preserves_the_config_body_format() {
        assert!(properties_to_string(&HashMap::new()).is_empty());
        let properties = HashMap::from([
            (CheetahString::from("empty"), CheetahString::new()),
            (CheetahString::from("label"), CheetahString::from("值=a:b")),
        ]);
        let body = properties_to_string(&properties);
        let mut lines: Vec<_> = body.split_char('\n').collect();
        lines.sort_unstable();
        assert_eq!(lines, ["empty=", "label=值=a:b"]);
    }

    #[test]
    fn test_string_to_properties_valid_input() {
        let input = r#"
             # This is a comment
             key1=value1
             key2 = value2
             key3=value3
         "#;

        let result = string_to_properties(input).expect("Parsing should succeed");
        let mut expected = HashMap::new();
        expected.insert(CheetahString::from("key1"), CheetahString::from("value1"));
        expected.insert(CheetahString::from("key2"), CheetahString::from("value2"));
        expected.insert(CheetahString::from("key3"), CheetahString::from("value3"));

        assert_eq!(result, expected);
    }

    #[test]
    fn properties_accept_mixed_line_endings() {
        let input = "# broker\rbrokerName=broker-a\rlistenPort=10911\r\n! override\nlistenPort=10919";
        let properties = string_to_properties(input).unwrap();

        assert_eq!(properties["brokerName"], "broker-a");
        assert_eq!(properties["listenPort"], "10919");
    }

    #[test]
    fn test_string_to_properties_accepts_whitespace_separators() {
        let input = "listenPort 10919\nbindAddress\t2001:db8::1\nmessage\x0c  a=b c\n\
                     key \t: =value\nhost = ::1\nraw\\ key=value\npath\\\\ tail";
        let result = string_to_properties(input).unwrap();

        assert_eq!(result["listenPort"], "10919");
        assert_eq!(result["bindAddress"], "2001:db8::1");
        assert_eq!(result["message"], "a=b c");
        assert_eq!(result["key"], "=value");
        assert_eq!(result["host"], "::1");
        assert_eq!(result[r"raw\ key"], "value");
        assert_eq!(result[r"path\\"], "tail");
    }

    #[test]
    fn escaped_separators_stay_in_property_keys() {
        let input = r"
            zone\:east=1
            zone\:west=2
            a\=b:3
            path\\=4
        ";
        let properties = string_to_properties(input).unwrap();

        assert_eq!(properties[r"zone\:east"], "1");
        assert_eq!(properties[r"zone\:west"], "2");
        assert_eq!(properties[r"a\=b"], "3");
        assert_eq!(properties[r"path\\"], "4");
    }

    #[test]
    fn test_string_to_properties_accepts_colon_separator() {
        let input = r#"
             brokerName:broker-a
             namesrvAddr=127.0.0.1:9876
             storePathRootDir:C:\rocketmq\store
         "#;

        let result = string_to_properties(input).expect("Parsing should succeed");
        let mut expected = HashMap::new();
        expected.insert(CheetahString::from("brokerName"), CheetahString::from("broker-a"));
        expected.insert(
            CheetahString::from("namesrvAddr"),
            CheetahString::from("127.0.0.1:9876"),
        );
        expected.insert(
            CheetahString::from("storePathRootDir"),
            CheetahString::from(r"C:\rocketmq\store"),
        );

        assert_eq!(result, expected);
    }

    #[test]
    fn test_string_to_properties_matches_java_empty_value_line() {
        let input = r#"
             key1=value1
             invalid_line
             ! bang comments are also supported by java.util.Properties
         "#;

        let result = string_to_properties(input).expect("Parsing should succeed");

        assert_eq!(
            result.get(&CheetahString::from("key1")),
            Some(&CheetahString::from("value1"))
        );
        assert_eq!(
            result.get(&CheetahString::from("invalid_line")),
            Some(&CheetahString::new())
        );
    }
}
