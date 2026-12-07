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

//! Direct JSON writers for [`TopicRouteData`] responses.
//!
//! A NameServer encodes one route for every route read. Through serde the encoding built
//! intermediate maps and key strings and regrew its buffer several times, about a tenth of the
//! NameServer's CPU per read. These writers produce the bytes serde_json produces: the legacy form
//! keeps each map's iteration order, the standard form sorts map keys as strings, as Java's
//! `MapSortField` does. The tests hold both to serde_json.

use std::collections::HashMap;

use cheetah_string::CheetahString;

use crate::protocol::header_codec::write_json_string;
use crate::protocol::route::route_data_view::BrokerData;
use crate::protocol::route::route_data_view::QueueData;
use crate::protocol::route::topic_route_data::TopicRouteData;
use crate::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;

/// How a writer orders the keys of each JSON object built from a map.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MapKeyOrder {
    /// The map's own iteration order, as serde_json writes a `HashMap`.
    Iteration,
    /// Keys sorted by their JSON string form, so broker id `10` sorts before `2`.
    Sorted,
}

pub(super) fn encode(route: &TopicRouteData, order: MapKeyOrder) -> Vec<u8> {
    let mut out = Vec::with_capacity(estimated_len(route));
    write_route(&mut out, route, order);
    out
}

/// Sizes the buffer so a typical route is written without regrowing it. Escaped characters
/// and large filter or mapping tables may still grow it.
fn estimated_len(route: &TopicRouteData) -> usize {
    let mut len = 128 + route.order_topic_conf.as_ref().map_or(0, CheetahString::len);
    for queue in &route.queue_datas {
        len += 96 + queue.broker_name.len();
    }
    for broker in &route.broker_datas {
        len += 112 + broker.cluster().len() + broker.broker_name().len();
        len += broker.zone_name().map_or(0, CheetahString::len);
        len += broker
            .broker_addrs()
            .values()
            .map(|addr| 24 + addr.len())
            .sum::<usize>();
    }
    len += 64 * route.filter_server_table.len();
    len += 192 * route.topic_queue_mapping_by_broker.as_ref().map_or(0, HashMap::len);
    len
}

fn write_route(out: &mut Vec<u8>, route: &TopicRouteData, order: MapKeyOrder) {
    out.extend_from_slice(b"{\"orderTopicConf\":");
    write_optional_string(out, route.order_topic_conf.as_ref());
    out.extend_from_slice(b",\"queueDatas\":[");
    for (index, queue) in route.queue_datas.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_queue_data(out, queue);
    }
    out.extend_from_slice(b"],\"brokerDatas\":[");
    for (index, broker) in route.broker_datas.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_broker_data(out, broker, order);
    }
    out.extend_from_slice(b"],\"filterServerTable\":");
    write_string_keyed_map(out, &route.filter_server_table, order, |out, servers| {
        write_string_array(out, servers)
    });
    out.extend_from_slice(b",\"topicQueueMappingByBroker\":");
    match &route.topic_queue_mapping_by_broker {
        Some(mapping) => write_string_keyed_map(out, mapping, order, |out, info| write_mapping_info(out, info, order)),
        None => out.extend_from_slice(b"null"),
    }
    out.push(b'}');
}

fn write_queue_data(out: &mut Vec<u8>, queue: &QueueData) {
    out.extend_from_slice(b"{\"brokerName\":");
    write_json_string(out, &queue.broker_name);
    out.extend_from_slice(b",\"readQueueNums\":");
    write_integer(out, queue.read_queue_nums);
    out.extend_from_slice(b",\"writeQueueNums\":");
    write_integer(out, queue.write_queue_nums);
    out.extend_from_slice(b",\"perm\":");
    write_integer(out, queue.perm);
    out.extend_from_slice(b",\"topicSysFlag\":");
    write_integer(out, queue.topic_sys_flag);
    out.push(b'}');
}

fn write_broker_data(out: &mut Vec<u8>, broker: &BrokerData, order: MapKeyOrder) {
    out.extend_from_slice(b"{\"cluster\":");
    write_json_string(out, broker.cluster());
    out.extend_from_slice(b",\"brokerName\":");
    write_json_string(out, broker.broker_name());
    out.extend_from_slice(b",\"brokerAddrs\":");
    write_integer_keyed_map(out, broker.broker_addrs(), order, |out, addr| {
        write_json_string(out, addr)
    });
    out.extend_from_slice(b",\"zoneName\":");
    write_optional_string(out, broker.zone_name());
    out.extend_from_slice(b",\"enableActingMaster\":");
    write_bool(out, broker.enable_acting_master());
    out.push(b'}');
}

fn write_mapping_info(out: &mut Vec<u8>, info: &TopicQueueMappingInfo, order: MapKeyOrder) {
    out.extend_from_slice(b"{\"topic\":");
    write_optional_string(out, info.topic.as_ref());
    out.extend_from_slice(b",\"scope\":");
    write_optional_string(out, info.scope.as_ref());
    out.extend_from_slice(b",\"totalQueues\":");
    write_integer(out, info.total_queues);
    out.extend_from_slice(b",\"bname\":");
    write_optional_string(out, info.bname.as_ref());
    out.extend_from_slice(b",\"epoch\":");
    write_integer(out, info.epoch);
    out.extend_from_slice(b",\"dirty\":");
    write_bool(out, info.dirty);
    out.extend_from_slice(b",\"currIdMap\":");
    match &info.curr_id_map {
        Some(curr_id_map) => write_integer_keyed_map(out, curr_id_map, order, |out, id| write_integer(out, *id)),
        None => out.extend_from_slice(b"null"),
    }
    out.push(b'}');
}

fn write_string_array(out: &mut Vec<u8>, values: &[CheetahString]) {
    out.push(b'[');
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write_json_string(out, value);
    }
    out.push(b']');
}

fn write_string_keyed_map<V>(
    out: &mut Vec<u8>,
    map: &HashMap<CheetahString, V>,
    order: MapKeyOrder,
    write_value: impl Fn(&mut Vec<u8>, &V),
) {
    let write_entry = |out: &mut Vec<u8>, index: usize, key: &CheetahString, value: &V| {
        if index > 0 {
            out.push(b',');
        }
        write_json_string(out, key);
        out.push(b':');
        write_value(out, value);
    };
    out.push(b'{');
    if order == MapKeyOrder::Sorted && map.len() > 1 {
        let mut entries: Vec<_> = map.iter().collect();
        entries.sort_unstable_by(|(left, _), (right, _)| left.as_str().cmp(right.as_str()));
        for (index, (key, value)) in entries.into_iter().enumerate() {
            write_entry(out, index, key, value);
        }
    } else {
        for (index, (key, value)) in map.iter().enumerate() {
            write_entry(out, index, key, value);
        }
    }
    out.push(b'}');
}

/// Writes integer keys as JSON strings, as serde_json does for integer map keys.
fn write_integer_keyed_map<K, V>(
    out: &mut Vec<u8>,
    map: &HashMap<K, V>,
    order: MapKeyOrder,
    write_value: impl Fn(&mut Vec<u8>, &V),
) where
    K: itoa::Integer + Copy,
{
    let write_entry = |out: &mut Vec<u8>, index: usize, key: K, value: &V| {
        if index > 0 {
            out.push(b',');
        }
        out.push(b'"');
        write_integer(out, key);
        out.extend_from_slice(b"\":");
        write_value(out, value);
    };
    out.push(b'{');
    if order == MapKeyOrder::Sorted && map.len() > 1 {
        let mut entries: Vec<_> = map.iter().map(|(key, value)| (*key, value)).collect();
        entries.sort_unstable_by(|(left, _), (right, _)| {
            let mut left_text = itoa::Buffer::new();
            let mut right_text = itoa::Buffer::new();
            left_text.format(*left).cmp(right_text.format(*right))
        });
        for (index, (key, value)) in entries.into_iter().enumerate() {
            write_entry(out, index, key, value);
        }
    } else {
        for (index, (key, value)) in map.iter().enumerate() {
            write_entry(out, index, *key, value);
        }
    }
    out.push(b'}');
}

fn write_optional_string(out: &mut Vec<u8>, value: Option<&CheetahString>) {
    match value {
        Some(value) => write_json_string(out, value),
        None => out.extend_from_slice(b"null"),
    }
}

fn write_integer(out: &mut Vec<u8>, value: impl itoa::Integer) {
    out.extend_from_slice(itoa::Buffer::new().format(value).as_bytes());
}

fn write_bool(out: &mut Vec<u8>, value: bool) {
    out.extend_from_slice(if value { b"true" } else { b"false" });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;

    use super::*;

    /// The serde encoding the standard writer replaced; the reference it must match.
    #[derive(Serialize)]
    struct SerdeStandardRoute<'a> {
        #[serde(rename = "orderTopicConf")]
        order_topic_conf: Option<&'a CheetahString>,
        #[serde(rename = "queueDatas")]
        queue_datas: &'a [QueueData],
        #[serde(rename = "brokerDatas")]
        broker_datas: Vec<SerdeStandardBroker<'a>>,
        #[serde(rename = "filterServerTable")]
        filter_server_table: BTreeMap<String, &'a Vec<CheetahString>>,
        #[serde(rename = "topicQueueMappingByBroker")]
        topic_queue_mapping_by_broker: Option<BTreeMap<String, SerdeStandardMappingInfo<'a>>>,
    }

    #[derive(Serialize)]
    struct SerdeStandardBroker<'a> {
        cluster: &'a str,
        #[serde(rename = "brokerName")]
        broker_name: &'a CheetahString,
        #[serde(rename = "brokerAddrs")]
        broker_addrs: BTreeMap<String, &'a CheetahString>,
        #[serde(rename = "zoneName")]
        zone_name: Option<&'a CheetahString>,
        #[serde(rename = "enableActingMaster")]
        enable_acting_master: bool,
    }

    #[derive(Serialize)]
    struct SerdeStandardMappingInfo<'a> {
        topic: Option<&'a CheetahString>,
        scope: Option<&'a CheetahString>,
        #[serde(rename = "totalQueues")]
        total_queues: i32,
        bname: Option<&'a CheetahString>,
        epoch: i64,
        dirty: bool,
        #[serde(rename = "currIdMap")]
        curr_id_map: Option<BTreeMap<String, i32>>,
    }

    fn serde_standard(route: &TopicRouteData) -> Vec<u8> {
        let reference = SerdeStandardRoute {
            order_topic_conf: route.order_topic_conf.as_ref(),
            queue_datas: &route.queue_datas,
            broker_datas: route
                .broker_datas
                .iter()
                .map(|broker| SerdeStandardBroker {
                    cluster: broker.cluster(),
                    broker_name: broker.broker_name(),
                    broker_addrs: broker
                        .broker_addrs()
                        .iter()
                        .map(|(id, addr)| (id.to_string(), addr))
                        .collect(),
                    zone_name: broker.zone_name(),
                    enable_acting_master: broker.enable_acting_master(),
                })
                .collect(),
            filter_server_table: route
                .filter_server_table
                .iter()
                .map(|(addr, servers)| (addr.to_string(), servers))
                .collect(),
            topic_queue_mapping_by_broker: route.topic_queue_mapping_by_broker.as_ref().map(|mapping| {
                mapping
                    .iter()
                    .map(|(name, info)| {
                        let info = SerdeStandardMappingInfo {
                            topic: info.topic.as_ref(),
                            scope: info.scope.as_ref(),
                            total_queues: info.total_queues,
                            bname: info.bname.as_ref(),
                            epoch: info.epoch,
                            dirty: info.dirty,
                            curr_id_map: info
                                .curr_id_map
                                .as_ref()
                                .map(|ids| ids.iter().map(|(id, mapped)| (id.to_string(), *mapped)).collect()),
                        };
                        (name.to_string(), info)
                    })
                    .collect()
            }),
        };
        serde_json::to_vec(&reference).unwrap()
    }

    fn assert_matches_serde(route: &TopicRouteData) {
        assert_eq!(
            String::from_utf8(encode(route, MapKeyOrder::Iteration)).unwrap(),
            serde_json::to_string(route).unwrap(),
            "legacy encoding differs from serde_json"
        );
        assert_eq!(
            String::from_utf8(encode(route, MapKeyOrder::Sorted)).unwrap(),
            String::from_utf8(serde_standard(route)).unwrap(),
            "standard encoding differs from the serde reference"
        );
    }

    /// Small deterministic generator, so the test needs no extra dependency.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            self.0 >> 33
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        fn text(&mut self) -> CheetahString {
            const PIECES: [&str; 12] = [
                "broker-a",
                "10.0.0.1:10911",
                "",
                "\"",
                "\\",
                "\n\t\r",
                "\u{0008}\u{000c}",
                "\u{0000}\u{001f}",
                "\u{007f}",
                "主题",
                "🚀",
                "/slash",
            ];
            let pieces = self.below(4);
            let mut text = String::new();
            for _ in 0..pieces {
                text.push_str(PIECES[self.below(PIECES.len() as u64) as usize]);
            }
            CheetahString::from(text)
        }

        fn optional_text(&mut self) -> Option<CheetahString> {
            (self.below(3) > 0).then(|| self.text())
        }
    }

    fn random_route(rng: &mut Lcg) -> TopicRouteData {
        let queue_datas = (0..rng.below(4))
            .map(|_| {
                QueueData::new(
                    rng.text(),
                    rng.next() as u32,
                    rng.below(64) as u32,
                    rng.below(8) as u32,
                    u32::MAX - rng.below(2) as u32,
                )
            })
            .collect();
        let broker_datas = (0..rng.below(4))
            .map(|_| {
                let broker_addrs = (0..rng.below(5))
                    .map(|_| {
                        let id = match rng.below(4) {
                            0 => u64::MAX - rng.below(3),
                            _ => rng.below(24),
                        };
                        (id, rng.text())
                    })
                    .collect();
                let mut broker = BrokerData::new(rng.text(), rng.text(), broker_addrs, rng.optional_text());
                broker.set_enable_acting_master(rng.below(2) == 1);
                broker
            })
            .collect();
        let filter_server_table = (0..rng.below(4))
            .map(|_| (rng.text(), (0..rng.below(3)).map(|_| rng.text()).collect()))
            .collect();
        let topic_queue_mapping_by_broker = (rng.below(3) > 0).then(|| {
            (0..rng.below(4))
                .map(|_| {
                    let curr_id_map = (rng.below(3) > 0).then(|| {
                        (0..rng.below(5))
                            .map(|_| (rng.below(24) as i32 - 4, rng.next() as i32))
                            .collect()
                    });
                    let info = TopicQueueMappingInfo {
                        topic: rng.optional_text(),
                        scope: rng.optional_text(),
                        total_queues: rng.next() as i32,
                        bname: rng.optional_text(),
                        epoch: rng.next() as i64 - (1 << 30),
                        dirty: rng.below(2) == 1,
                        curr_id_map,
                    };
                    (rng.text(), info)
                })
                .collect()
        });
        TopicRouteData {
            order_topic_conf: rng.optional_text(),
            queue_datas,
            broker_datas,
            filter_server_table,
            topic_queue_mapping_by_broker,
        }
    }

    #[test]
    fn empty_route_matches_serde() {
        assert_matches_serde(&TopicRouteData::default());
        let route = TopicRouteData {
            topic_queue_mapping_by_broker: Some(HashMap::new()),
            ..Default::default()
        };
        assert_matches_serde(&route);
    }

    #[test]
    fn typical_route_matches_serde() {
        let broker_addrs = HashMap::from([
            (0, CheetahString::from("10.0.0.1:10911")),
            (1, CheetahString::from("10.0.0.2:10911")),
            (10, CheetahString::from("10.0.0.10:10911")),
            (2, CheetahString::from("10.0.0.3:10911")),
        ]);
        let route = TopicRouteData {
            queue_datas: vec![QueueData::new(CheetahString::from("broker-a"), 8, 8, 6, 0)],
            broker_datas: vec![BrokerData::new(
                CheetahString::from("DefaultCluster"),
                CheetahString::from("broker-a"),
                broker_addrs,
                None,
            )],
            ..Default::default()
        };
        assert_matches_serde(&route);
        let standard = String::from_utf8(encode(&route, MapKeyOrder::Sorted)).unwrap();
        assert!(standard.contains(
            r#""brokerAddrs":{"0":"10.0.0.1:10911","1":"10.0.0.2:10911","10":"10.0.0.10:10911","2":"10.0.0.3:10911"}"#
        ));
    }

    #[test]
    fn generated_routes_match_serde() {
        let mut rng = Lcg(20_261_206);
        for _ in 0..2_000 {
            assert_matches_serde(&random_route(&mut rng));
        }
    }

    #[test]
    fn estimate_covers_a_typical_route() {
        let route = TopicRouteData {
            queue_datas: (0..4)
                .map(|index| QueueData::new(CheetahString::from(format!("broker-{index}")), 8, 8, 6, 0))
                .collect(),
            broker_datas: (0..4)
                .map(|index| {
                    BrokerData::new(
                        CheetahString::from("DefaultCluster"),
                        CheetahString::from(format!("broker-{index}")),
                        HashMap::from([(0, CheetahString::from(format!("10.0.0.{index}:10911")))]),
                        None,
                    )
                })
                .collect(),
            ..Default::default()
        };
        let encoded = encode(&route, MapKeyOrder::Sorted);
        assert!(encoded.len() <= estimated_len(&route), "{} bytes", encoded.len());
    }
}
