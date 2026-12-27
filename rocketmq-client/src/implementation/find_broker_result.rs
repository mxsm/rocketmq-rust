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

#[derive(Debug, Clone, Default)]
pub struct FindBrokerResult {
    pub broker_addr: CheetahString,
    pub slave: bool,
    pub broker_version: i32,
}

impl Display for FindBrokerResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FindBrokerResult [broker_addr={}, slave={}, broker_version={}]",
            self.broker_addr, self.slave, self.broker_version
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker(addr: &'static str, slave: bool, broker_version: i32) -> FindBrokerResult {
        FindBrokerResult {
            broker_addr: CheetahString::from_static_str(addr),
            slave,
            broker_version,
        }
    }

    #[test]
    fn default_and_explicit_fields() {
        let default = FindBrokerResult::default();
        assert!(default.broker_addr.is_empty());
        assert!(!default.slave);
        assert_eq!(default.broker_version, 0);

        for (addr, slave, version) in [
            ("", false, 0),
            ("127.0.0.1:10911", false, 100),
            ("192.168.1.100:10911", false, 500),
            ("192.168.1.101:10911", true, 500),
        ] {
            let result = broker(addr, slave, version);
            assert_eq!(result.broker_addr.as_str(), addr);
            assert_eq!(result.slave, slave);
            assert_eq!(result.broker_version, version);
        }
    }

    #[test]
    fn address_formats_and_version_boundaries() {
        for addr in [
            "127.0.0.1:10911",
            "192.168.1.100:10911",
            "broker.example.com:10911",
            "localhost:10911",
            "[::1]:10911",
            "10.0.0.1:9876",
        ] {
            let result = FindBrokerResult {
                broker_addr: CheetahString::from_string(addr.to_string()),
                slave: false,
                broker_version: 100,
            };
            assert_eq!(result.broker_addr.as_str(), addr);
        }
        for version in [-1, 0, 1, 100, 500, 999, i32::MAX] {
            assert_eq!(broker("test:10911", false, version).broker_version, version);
        }
    }

    #[test]
    fn cloned_fields_are_independent() {
        let original = broker("10.0.0.1:10911", true, 200);
        let cloned = original.clone();
        assert_eq!(cloned.broker_addr, original.broker_addr);
        assert_eq!(cloned.slave, original.slave);
        assert_eq!(cloned.broker_version, original.broker_version);

        for (before, after) in [("old:10911", "new:10911"), ("original:10911", "modified:10911")] {
            let mut result = broker(before, false, 100);
            let cloned = result.clone();
            result.broker_addr = CheetahString::from_static_str(after);
            result.slave = true;
            result.broker_version = 200;
            assert_eq!(
                (result.broker_addr.as_str(), result.slave, result.broker_version),
                (after, true, 200)
            );
            assert_eq!(
                (cloned.broker_addr.as_str(), cloned.slave, cloned.broker_version),
                (before, false, 100)
            );
        }
    }

    #[test]
    fn debug_includes_all_fields() {
        let debug = format!("{:?}", broker("localhost:10911", false, 123));
        for part in ["FindBrokerResult", "localhost:10911", "false", "123"] {
            assert!(debug.contains(part), "{part} missing from {debug}");
        }
    }

    #[test]
    fn display_for_master_and_slave() {
        for (result, expected) in [
            (
                broker("127.0.0.1:10911", false, 100),
                "FindBrokerResult [broker_addr=127.0.0.1:10911, slave=false, broker_version=100]",
            ),
            (
                broker("192.168.1.50:10911", true, 456),
                "FindBrokerResult [broker_addr=192.168.1.50:10911, slave=true, broker_version=456]",
            ),
            (
                broker("test:10911", true, 789),
                "FindBrokerResult [broker_addr=test:10911, slave=true, broker_version=789]",
            ),
        ] {
            assert_eq!(format!("{result}"), expected);
            assert_eq!(result.to_string(), expected);
        }
    }

    #[test]
    fn optional_and_fallible_results() {
        let found = Some(broker("broker:10911", false, 100));
        let missing: Option<FindBrokerResult> = None;
        assert_eq!(found.as_ref().map(|r| r.broker_addr.as_str()), Some("broker:10911"));
        assert!(missing.is_none());

        let success: Result<_, &str> = Ok(broker("success:10911", false, 100));
        let failure: Result<FindBrokerResult, _> = Err("Broker not found");
        assert!(matches!(success, Ok(result) if result.broker_addr == "success:10911"));
        assert!(failure.is_err());
    }

    #[test]
    fn broker_lists_preserve_roles_and_order() {
        let results = [
            broker("broker1:10911", false, 100),
            broker("broker2:10911", true, 100),
            broker("broker3:10911", true, 200),
        ];
        assert!(!results[0].slave);
        assert!(results[1].slave);
        assert_eq!(results[2].broker_version, 200);

        for (brokers, slave, expected) in [
            (
                [
                    broker("master1:10911", false, 100),
                    broker("slave1:10911", true, 100),
                    broker("master2:10911", false, 200),
                ],
                false,
                ["master1:10911", "master2:10911"],
            ),
            (
                [
                    broker("master:10911", false, 100),
                    broker("slave1:10911", true, 100),
                    broker("slave2:10911", true, 100),
                ],
                true,
                ["slave1:10911", "slave2:10911"],
            ),
        ] {
            let addresses: Vec<_> = brokers
                .iter()
                .filter(|r| r.slave == slave)
                .map(|r| r.broker_addr.as_str())
                .collect();
            assert_eq!(addresses, expected);
        }
    }
}
