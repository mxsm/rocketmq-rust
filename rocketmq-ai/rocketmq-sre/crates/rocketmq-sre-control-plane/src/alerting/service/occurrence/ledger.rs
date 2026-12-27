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

//! Persistence primitives shared by comparison and the promoted writer.

use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};

use super::*;

type Failure = ControlPlaneRequestFailure;
type Tx<'a> = Transaction<'a, Postgres>;

pub(super) fn invalid() -> Failure {
    Failure::configuration("invalid persisted alert ordering context")
}

fn digest(value: impl serde::Serialize) -> Result<Vec<u8>, Failure> {
    let bytes = serde_json::to_vec(&value).map_err(ControlPlaneError::configuration_source)?;
    Ok(Sha256::digest(bytes).to_vec())
}

fn instant(value: &str) -> Result<DateTime<Utc>, Failure> {
    value.parse().map_err(|_| invalid())
}

impl Observation {
    pub(super) async fn lock_stream(&self, tx: &mut Tx<'_>) -> Result<Uuid, Failure> {
        let stream = &self.key.cycle.stream;
        let generation = i64::try_from(self.key.cycle.generation.id).map_err(|_| invalid())?;
        let mode = match self.key.cycle.generation.mode {
            Mode::EventTime => "event_time",
            Mode::StrictSequence => "strict_sequence",
        };
        let source = match &stream.id {
            SourceId::Upstream(id) => digest(("fingerprint", id))?,
            SourceId::Fallback { alert_name } => digest(("fallback", alert_name))?,
        };
        let target = match &stream.target {
            Target::Consumer { group, topic } => digest(("consumer_group", group, topic))?,
            Target::Resource(kind, key) => digest((kind, key))?,
        };
        // A conflicting INSERT waits for the creator. The separate read gets
        // a fresh READ COMMITTED snapshot before looking up heads or replays.
        sqlx::query(
            "INSERT INTO alert_shadow_streams
              (id, tenant_id, cluster_id, source, generation, ordering_mode, source_key, target_key)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
             ON CONFLICT (tenant_id,cluster_id,source,generation,source_key,target_key) DO NOTHING",
        )
        .bind(Uuid::new_v4())
        .bind(stream.tenant.as_uuid())
        .bind(stream.cluster.as_uuid())
        .bind(source_name(stream.source))
        .bind(generation)
        .bind(mode)
        .bind(&source)
        .bind(&target)
        .execute(&mut **tx)
        .await?;
        let id = sqlx::query_scalar(
            "SELECT id FROM alert_shadow_streams WHERE tenant_id=$1 AND cluster_id=$2 AND source=$3
             AND generation=$4 AND source_key=$5 AND target_key=$6 FOR UPDATE",
        )
        .bind(stream.tenant.as_uuid())
        .bind(stream.cluster.as_uuid())
        .bind(source_name(stream.source))
        .bind(generation)
        .bind(source)
        .bind(target)
        .fetch_one(&mut **tx)
        .await?;
        Ok(id)
    }

    pub(super) fn alias_keys(&self, upstream: &str) -> Vec<String> {
        let cycle = &self.key.cycle;
        let mut aliases = vec![upstream.to_owned()];
        if let (SourceId::Fallback { alert_name }, Target::Consumer { topic, .. }) =
            (&cycle.stream.id, &cycle.stream.target)
        {
            // The older fallback omitted the group. Never infer this from a
            // fingerprint prefix: only the original webhook proves provenance.
            let material = format!(
                "{}|{}|{}|{}",
                cycle.stream.cluster,
                alert_name,
                topic,
                cycle.start.timestamp_millis()
            );
            aliases.push(format!(
                "sha256:{}",
                rocketmq_sre_contracts::encode_lower_hex(Sha256::digest(material.as_bytes()))
            ));
        }
        aliases
    }

    pub(super) async fn aliases(&self, tx: &mut Tx<'_>, id: Uuid, upstream: &str) -> Result<(), Failure> {
        let aliases = self.alias_keys(upstream);
        sqlx::query(
            "INSERT INTO alert_shadow_aliases (stream_id,legacy_source_event_id)
             SELECT $1, unnest($2::text[]) ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(aliases)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub(super) fn identity(&self) -> Result<(i64, Vec<u8>), Failure> {
        let number = match self.key.id {
            Identifier::Derived(id) => i64::try_from(id).map_err(|_| invalid())?,
            Identifier::Explicit(id) => id,
        };
        let content = digest((
            self.status,
            self.occurred_at,
            self.ends_at,
            self.severity,
            &self.symptom,
            &self.summary,
            &self.labels,
            &self.evidence,
        ))?;
        Ok((number, content))
    }

    pub(super) async fn head(&self, tx: &mut Tx<'_>, stream: Uuid) -> Result<Option<Head>, Failure> {
        sqlx::query(
            "SELECT d.cycle_key,d.occurred_key,d.ordering_id,d.status,d.incident_id,d.legacy_alert_id
             FROM alert_shadow_streams s JOIN alert_shadow_details d ON d.id=s.head_id AND d.stream_id=s.id
             WHERE s.id=$1",
        )
        .bind(stream)
        .fetch_optional(&mut **tx)
        .await?
        .map(|row| Head::read(&row, &self.key.cycle))
        .transpose()
    }
}

pub(super) fn previous(row: &PgRow, digest: &[u8]) -> Result<(bool, Outcome), Failure> {
    let outcome = match row.try_get::<&str, _>("correlation_result")? {
        "linked" => Outcome::Linked(IncidentId::from_uuid(row.try_get("incident_id")?)),
        "unmatched" => Outcome::Unmatched,
        "historical" => Outcome::Historical,
        "unverified" => Outcome::Unverified,
        _ => return Err(invalid()),
    };
    Ok((row.try_get::<&[u8], _>("content_digest")? == digest, outcome))
}

pub(super) struct Head {
    pub(super) alert_id: Uuid,
    pub(super) key: Key,
    occurred_at: DateTime<Utc>,
    pub(super) status: AlertStatus,
    pub(super) incident: Option<IncidentId>,
}

impl Head {
    fn read(row: &PgRow, cycle: &Cycle) -> Result<Self, Failure> {
        let mut prior = cycle.clone();
        prior.start = instant(row.try_get("cycle_key")?)?;
        let number = row.try_get("ordering_id")?;
        let id = match prior.generation.mode {
            Mode::StrictSequence => Identifier::Explicit(number),
            Mode::EventTime => Identifier::Derived(u64::try_from(number).map_err(|_| invalid())?),
        };
        Ok(Self {
            alert_id: row.try_get("legacy_alert_id")?,
            key: Key { cycle: prior, id },
            occurred_at: instant(row.try_get("occurred_key")?)?,
            status: match row.try_get::<&str, _>("status")? {
                "firing" => AlertStatus::Firing,
                "resolved" => AlertStatus::Resolved,
                _ => return Err(invalid()),
            },
            incident: row
                .try_get::<Option<Uuid>, _>("incident_id")?
                .map(IncidentId::from_uuid),
        })
    }

    pub(super) fn position(&self) -> Position<'_> {
        Position {
            key: &self.key,
            occurred_at: self.occurred_at,
            status: self.status,
        }
    }
}
