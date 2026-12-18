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

use super::Target::{Broker, Client, Cluster, Object};
use super::*;

fn sizes(brokers: usize, objects: usize, clients: usize) -> Sizes {
    Sizes {
        brokers: Some(brokers),
        objects: Some(objects),
        clients: Some(clients),
    }
}

fn plan(kind: Kind, sql: &str) -> Plan {
    Plan::compile(kind, Some(sql), DEFAULT_MAX_CALLS).unwrap()
}

#[derive(Default)]
struct Fixture {
    rows: Vec<Row>,
    calls: Vec<(Read, Target)>,
}

impl Fixture {
    fn with_rows(brokers: &[usize]) -> Self {
        Self {
            rows: brokers
                .iter()
                .map(|&broker| Row {
                    broker,
                    ..Row::default()
                })
                .collect(),
            calls: Vec::new(),
        }
    }
}

impl Observer for Fixture {
    fn rows(&self) -> &[Row] {
        &self.rows
    }

    fn read(&mut self, read: Read, target: Target) -> Result<(), PlanError> {
        self.calls.push((read, target));
        match (read, target) {
            (Read::GroupLag | Read::QueueProgress, Broker(broker)) => {
                for (index, row) in self.rows.iter_mut().enumerate().filter(|(_, row)| row.broker == broker) {
                    row.values
                        .insert("lag", Value::Long(if index == 0 { 5 } else { 10001 }));
                }
            }
            (Read::GroupConnections, Object { object, .. }) => {
                let row = &mut self.rows[object];
                if object == 1 {
                    row.values.insert("clients", Value::Long(0));
                    row.values.insert("owner", Value::Null);
                } else {
                    row.values.insert("clients", Value::Long(2));
                    row.clients = vec![0, 1];
                }
            }
            (Read::QueueConnections, Broker(_)) => {
                for row in &mut self.rows {
                    row.clients = vec![0, 1];
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[test]
fn a_budget_failure_or_unresolved_size_never_starts_inventory() {
    let mut observer = Fixture::default();
    let query = plan(Kind::Groups, "lag > 10000 AND owner IS NULL");
    assert!(matches!(
        query.schedule(sizes(10, 500, 100), Some(&mut observer)),
        Err(PlanError::Budget {
            required: 5111,
            limit: 200,
            symbolic: false
        })
    ));
    assert!(matches!(
        query.schedule(Sizes::default(), Some(&mut observer)),
        Err(PlanError::Incomplete)
    ));
    assert!(matches!(
        query.schedule(
            Sizes {
                brokers: Some(200),
                ..Sizes::default()
            },
            Some(&mut observer)
        ),
        Err(PlanError::Budget {
            required: 201,
            symbolic: true,
            ..
        })
    ));
    let query = plan(Kind::Topics, "rate > 1");
    assert!(matches!(
        query.schedule(sizes(1, usize::MAX / 2 + 1, 0), Some(&mut observer)),
        Err(PlanError::Overflow)
    ));
    assert!(matches!(
        query.schedule(sizes(3, usize::MAX / 2, 0), Some(&mut observer)),
        Err(PlanError::Overflow)
    ));
    assert!(observer.calls.is_empty());
}

#[test]
fn lag_and_connection_filters_narrow_the_next_batch() {
    let query = plan(Kind::Groups, "lag > 10000 AND clients > 0 AND owner IS NULL");
    let mut observer = Fixture::with_rows(&[0, 0, 0]);
    let counts = sizes(1, 3, 2);
    assert!(query.explain(counts).unwrap().contains("7 calls"));
    let actual = query.schedule(counts, Some(&mut observer)).unwrap();
    assert_eq!(
        observer.calls,
        [
            (Read::GroupInventory, Cluster),
            (Read::GroupLag, Broker(0)),
            (Read::GroupConnections, Object { object: 1, broker: 0 }),
            (Read::GroupConnections, Object { object: 2, broker: 0 }),
            (Read::ClientRuntime, Client(0)),
            (Read::ClientRuntime, Client(1)),
        ]
    );
    assert_eq!(actual.known, observer.calls.len());
    assert_eq!(query.decide(&observer.rows[1]).unwrap(), StrictMatch::NoMatch);
    assert_eq!(query.decide(&observer.rows[2]).unwrap(), StrictMatch::Unknown);
}

#[test]
fn a_decisive_disjunction_skips_connections_and_a_missing_lag_stays_unknown() {
    let query = plan(Kind::Groups, "lag > 10000 OR clients = 0");
    let mut observer = Fixture::with_rows(&[0, 0, 0]);
    assert_eq!(query.decide(&observer.rows[0]).unwrap(), StrictMatch::Unknown);
    query.schedule(sizes(1, 3, 0), Some(&mut observer)).unwrap();
    assert_eq!(
        observer.calls,
        [
            (Read::GroupInventory, Cluster),
            (Read::GroupLag, Broker(0)),
            (Read::GroupConnections, Object { object: 0, broker: 0 })
        ]
    );
}

#[test]
fn remaining_queues_share_one_resample_per_broker_and_one_report_per_client() {
    let query = plan(Kind::Queues, "lag > 10000 AND growth > 0 AND owner IS NULL");
    let mut observer = Fixture::with_rows(&[0, 1, 1]);
    query.schedule(sizes(2, 3, 2), Some(&mut observer)).unwrap();
    assert_eq!(
        observer.calls,
        [
            (Read::GroupInventory, Cluster),
            (Read::QueueProgress, Broker(0)),
            (Read::QueueProgress, Broker(1)),
            (Read::QueueConnections, Broker(0)),
            (Read::QueueConnections, Broker(1)),
            (Read::QueueGrowth, Broker(1)),
            (Read::ClientRuntime, Client(0)),
            (Read::ClientRuntime, Client(1)),
        ]
    );
}

#[test]
fn exact_budget_includes_shared_reads_once_and_reserves_both_samples() {
    for (kind, sql, counts, calls) in [
        (
            Kind::Groups,
            "topics > 1 AND consume_enabled = TRUE AND lag > 0",
            sizes(10, 500, 0),
            21,
        ),
        (
            Kind::Topics,
            "queues > 1 AND perm = 6 AND type = 'NORMAL' AND idle_days > 2 AND rate < 1",
            sizes(3, 3, 0),
            22,
        ),
        (
            Kind::Queues,
            "lag > 0 AND idle > 0 AND offset > 0 AND growth > 0",
            sizes(3, 3, 0),
            7,
        ),
        (
            Kind::Brokers,
            "disk > 0 AND version IS NOT NULL AND role IS NOT NULL AND in_sync = FALSE",
            sizes(3, 0, 0),
            7,
        ),
    ] {
        let query = Plan::compile(kind, Some(sql), calls).unwrap();
        let mut observer = Fixture::with_rows(&[0, 1, 2]);
        let actual = query.schedule(counts, Some(&mut observer)).unwrap();
        assert_eq!(observer.calls.len(), calls, "{kind:?}");
        assert_eq!(query.explain(counts).unwrap(), actual.describe(calls));
    }
}

#[test]
fn newly_discovered_clients_cannot_exceed_the_reservation() {
    let query = plan(Kind::Groups, "owner IS NULL");
    let mut observer = Fixture::with_rows(&[0]);
    assert!(matches!(
        query.schedule(sizes(1, 1, 1), Some(&mut observer)),
        Err(PlanError::InventoryChanged)
    ));
    assert_eq!(
        observer.calls,
        [
            (Read::GroupInventory, Cluster),
            (Read::GroupConnections, Object { object: 0, broker: 0 })
        ]
    );
}

#[test]
fn a_single_topic_can_require_both_samples_on_each_master() {
    let query = plan(Kind::Topics, "rate > 0");
    let mut observer = Fixture::with_rows(&[0]);
    let counts = sizes(2, 1, 0);
    let got = query.schedule(counts, Some(&mut observer)).unwrap();
    assert_eq!(got.known, 5);
    assert_eq!(
        observer.calls,
        [
            (Read::TopicInventory, Cluster),
            (Read::TopicStats, Object { object: 0, broker: 0 }),
            (Read::TopicStats, Object { object: 0, broker: 1 }),
            (Read::TopicRate, Object { object: 0, broker: 0 }),
            (Read::TopicRate, Object { object: 0, broker: 1 }),
        ]
    );
}

#[test]
fn a_decisive_constant_still_validates_names_but_reads_only_the_inventory() {
    let query = Plan::compile(Kind::Groups, Some("TRUE OR lag > 0 OR owner IS NULL"), 1).unwrap();
    let mut observer = Fixture::with_rows(&[0]);
    query.schedule(Sizes::default(), Some(&mut observer)).unwrap();
    assert_eq!(observer.calls, [(Read::GroupInventory, Cluster)]);
    assert!(matches!(
        Plan::compile(Kind::Groups, Some("TRUE OR lage > 0"), 1),
        Err(PlanError::Column("lag"))
    ));
}
