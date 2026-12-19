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

//! Suggest a preview only when the latest change to this group can be
//! identified from the journal alone. The preview verifies live state.

use rocketmq_filter::filter::StrictMatch;

use super::*;
use crate::next::plan::Undo;
use crate::next::render::Hint;

pub(super) struct Row {
    summary: Record,
    started: DateTime<Utc>,
    finished: Option<DateTime<Utc>>,
    undo_id: Option<String>,
}

impl Row {
    pub(super) fn new(entry: Entry, short: &str, scoped_group: bool) -> Self {
        let eligible = scoped_group && verified_disable(&entry);
        Self {
            summary: entry.summary(short),
            started: entry.intent.started,
            finished: entry.result.map(|r| r.finished),
            undo_id: eligible.then_some(entry.intent.id),
        }
    }
}

fn verified_disable(entry: &Entry) -> bool {
    let review = &entry.intent.plan.review;
    let Some(receipt) = &entry.result else {
        return false;
    };
    if review.action.is_some() || review.undo != Undo::Reversible || receipt.finished < entry.intent.started {
        return false;
    }
    let mut changed = false;
    for (broker, row) in &review.brokers {
        let Some(field) = row.fields.get("consume-enable") else {
            return false;
        };
        // An undo would also restore any other fields in this operation.
        if row.fields.len() != 1 || field.target != Value::Toggle(false) {
            return false;
        }
        match (field.current, receipt.brokers.get(broker).map(|r| r.outcome)) {
            (Some(Value::Toggle(true)), Some(Outcome::Verified)) => changed = true,
            (Some(Value::Toggle(false)), Some(Outcome::Unchanged)) => {}
            _ => return false,
        }
    }
    changed
}

fn latest(entries: &[Row]) -> Option<Hint> {
    let (first, earlier) = entries.split_first()?;
    let id = first.undo_id.as_deref()?;
    // Overlapping or unfinished intents cannot establish a last writer.
    if earlier
        .iter()
        .any(|entry| entry.finished.is_none_or(|t| t < entry.started || t >= first.started))
    {
        return None;
    }
    Hint::undo(id)
}

pub(super) fn select(
    mut entries: Vec<Row>,
    plan: &filter::Plan,
    file: Option<&Path>,
) -> Result<(Vec<Record>, Option<Hint>), QueryError> {
    entries.sort_by_key(|entry| std::cmp::Reverse(entry.started));
    // Filtering must never resurrect a superseded change or suggest a hidden row.
    let mut hint = latest(&entries).and_then(|hint| hint.context_file(file));
    let mut rows = Vec::new();
    for (index, entry) in entries.into_iter().enumerate() {
        match plan.match_record(&entry.summary)? {
            StrictMatch::Match => rows.push(entry.summary),
            StrictMatch::NoMatch if index == 0 => hint = None,
            StrictMatch::NoMatch => {}
            StrictMatch::Unknown => return Err(QueryError::Unavailable("Cannot evaluate the local operation filter.")),
        }
    }
    Ok((rows, hint))
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    use crate::next::columns::Kind as ListKind;
    use crate::next::plan::wire::operation_plan;

    fn disable(plan: &Plan, id: &str, time: i64) -> Entry {
        let started = DateTime::from_timestamp(time, 0).unwrap();
        let intent = Intent {
            version: 1,
            id: id.into(),
            started,
            note: Some(format!("change {time}")),
            plan: RecordedPlan::capture(plan).unwrap(),
        };
        let verified = BrokerResult {
            outcome: Outcome::Verified,
            version: Some(3),
        };
        let receipt = Receipt {
            version: 1,
            id: id.into(),
            intent_sha256: checksum(&serde_json::to_vec(&intent).unwrap()),
            finished: started + chrono::Duration::seconds(1),
            brokers: BTreeMap::from([("broker-a".into(), verified), ("broker-b".into(), verified)]),
            queues: vec![],
            log_level: None,
        };
        Entry {
            intent,
            result: Some(receipt),
        }
    }

    #[test]
    fn group_history_keeps_the_full_id_and_never_falls_back_to_a_hidden_change() {
        let plan = operation_plan(true, true);
        let all = filter::Plan::compile(ListKind::Ops, None, 200).unwrap();
        let old = || Row::new(disable(&plan, "a1234567", 1), "a", true);
        let recent = || Row::new(disable(&plan, "09876543", 5), "0", true);
        let path = std::env::temp_dir().join("test context.toml");
        let (rows, hint) = select(vec![old(), recent()], &all, Some(&path)).unwrap();
        assert_eq!(rows[0].address, "op/0");
        let next = serde_json::to_value(hint.unwrap()).unwrap();
        assert_eq!(next["effect"], "preview");
        assert_eq!(
            next["argv"],
            json!(["rocketmq-rs", "undo", "op/09876543", "--context-file", path])
        );
        let filter = filter::Plan::compile(ListKind::Ops, Some("note = 'change 1'"), 200).unwrap();
        let (rows, hint) = select(vec![old(), recent()], &filter, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].address, "op/a");
        assert!(hint.is_none());
        let unscoped = Row::new(disable(&plan, "09876543", 5), "0", false);
        assert!(latest(&[unscoped]).is_none());
        assert!(latest(&[]).is_none());
        for started in [5, 6] {
            let concurrent = Row::new(disable(&plan, "a1234567", started), "a", true);
            assert!(select(vec![recent(), concurrent], &all, None).unwrap().1.is_none());
        }
        let mut torn = disable(&plan, "09876543", 5);
        torn.result = None;
        assert!(latest(&[Row::new(torn, "0", true), old()]).is_none());
        let mut restored = disable(&plan, "09876543", 5);
        restored.intent.plan.review.action = Some(Action::Undo {
            source: "a1234567".into(),
            step: None,
        });
        assert!(latest(&[Row::new(restored, "0", true), old()]).is_none());
    }

    #[test]
    fn only_a_verified_single_field_disable_is_a_recovery_candidate() {
        let plan = operation_plan(true, false);
        let mut entry = disable(&plan, "a1234567", 5);
        let mark = |entry: &mut Entry, name: &str, outcome| {
            let result = entry.result.as_mut().unwrap();
            result.brokers.get_mut(name).unwrap().outcome = outcome;
        };
        mark(&mut entry, "broker-b", Outcome::Unchanged);
        assert!(verified_disable(&entry));
        for status in [
            Outcome::Unknown,
            Outcome::Failed,
            Outcome::NotAttempted,
            Outcome::Unchanged,
        ] {
            mark(&mut entry, "broker-a", status);
            assert!(!verified_disable(&entry));
        }
        mark(&mut entry, "broker-a", Outcome::Verified);
        entry.intent.plan.review.undo = Undo::Unavailable;
        assert!(!verified_disable(&entry));
        entry.intent.plan.review.undo = Undo::Reversible;
        let row = entry.intent.plan.review.brokers.get_mut("broker-a").unwrap();
        let field = row.fields["consume-enable"].clone();
        row.fields.insert("consume-broadcast-enable".into(), field);
        assert!(!verified_disable(&entry));
    }
}
