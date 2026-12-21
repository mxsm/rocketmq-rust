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

use super::*;
use crate::commands::command_catalog;

fn draft(command: &str, fields: &[(&str, &str)]) -> Draft {
    let spec = command_catalog().into_iter().find(|s| s.id == command).unwrap();
    let public = ProposalParams::from_fields(
        command.parse().unwrap(),
        fields.iter().map(|&(k, v)| (k.into(), v.into())),
    )
    .unwrap();
    Draft::new(&spec, &public)
}

fn pins() -> DoctorRequest {
    DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "East".into(),
        "Orders".into(),
        [
            ("a".into(), "127.0.0.1:10911".into()),
            ("b".into(), "127.0.0.1:10921".into()),
        ]
        .into_iter()
        .collect(),
    )
    .unwrap()
}

#[test]
fn trial_is_closed_by_default_and_public_form_fields_match_the_catalog() {
    let catalog = command_catalog();
    for &command in ProposalCommand::ALL {
        let spec = catalog.iter().find(|spec| spec.id == command.as_str()).unwrap();
        let trial = crate::agent::exposed_proposal(spec, None, true);
        assert!(trial.is_some(), "{}", spec.id);
        assert_eq!(
            crate::agent::exposed_proposal(spec, None, false).is_some(),
            spec.id == TOPIC
        );
        assert!(crate::agent::exposed_query(spec, None).is_none());
        let form = draft(spec.id, &[]);
        let fields: std::collections::BTreeSet<_> = form.fields().iter().filter(|f| !f.local).map(|f| f.name).collect();
        assert_eq!(fields, command.fields().collect(), "{}", spec.id);
        assert!(form.public().is_ok(), "invalid defaults for {}", spec.id);
        assert!(!fields.iter().any(|f| matches!(
            *f,
            "password" | "file" | "path" | "output_path" | "body" | "broker_addr" | "controller_address"
        )));
    }
    assert_eq!(
        catalog.iter().filter(|s| crate::agent::can_propose(s, true)).count(),
        55
    );
    let dangerous = catalog.iter().filter(|spec| spec.risk_level == RiskLevel::Dangerous);
    assert_eq!(dangerous.clone().count(), 18);
    for spec in dangerous {
        assert!(draft(spec.id, &[]).dangerous());
    }
}

#[test]
fn edits_cannot_redirect_an_approved_broker_or_name_a_system_topic() {
    let context = pins();
    let mut proposal = draft("auth.user.delete", &[("broker_name", "a"), ("username", "reader")]);
    let form = proposal.resolved(&context).unwrap();
    assert_eq!(form.raw_value("broker_addr"), Some("127.0.0.1:10911"));
    assert_eq!(proposal.confirmation("east"), "reader");
    let broker = proposal.fields().iter().position(|f| f.name == "broker_name").unwrap();
    assert!(proposal.edit(broker, "127.0.0.1:10911").is_err());
    proposal.edit(broker, "outside").unwrap();
    assert!(proposal.resolved(&context).is_err());
    for (id, fields) in [
        (
            "static_topic.update",
            vec![("topic", "Orders"), ("broker_names", "a,outside")],
        ),
        ("auth.acl.copy", vec![("from_broker", "a"), ("to_broker", "outside")]),
        ("topic.delete", vec![("topic", "TBW102"), ("cluster_name", "East")]),
        (
            "consumer.update_subscription_group",
            vec![("group_name", "workers"), ("cluster_name", "West")],
        ),
        (
            "consumer.set_consume_mode",
            vec![
                ("group_name", "workers"),
                ("topic_name", "TBW102"),
                ("broker_name", "a"),
            ],
        ),
    ] {
        assert!(draft(id, &fields).resolved(&context).is_err(), "{id}");
    }
}

#[test]
fn operator_inputs_are_required_locally_and_never_projected() {
    for (id, params, name) in [
        (
            "auth.user.create",
            vec![("username", "worker"), ("cluster_name", "East")],
            "password",
        ),
        ("export.metadata_rocksdb", vec![], "path"),
        ("producer.send_message", vec![("topic", "Orders")], "body"),
        ("message.dump_compaction_log", vec![], "file"),
    ] {
        let mut draft = draft(id, &params);
        assert_eq!(draft.user_fields(), [name]);
        assert!(draft.validate().is_err());
        let index = draft.fields().iter().position(|f| f.name == name).unwrap();
        draft.edit(index, "operator-private").unwrap();
        draft.validate().unwrap();
        let approval = draft.approval().unwrap();
        assert_eq!(approval.user_fields, [name]);
        assert!(approval.params.get(name).is_none());
        let receipt =
            rocketmq_tui_protocol::ProposalReceipt::executed(approval.params, true, vec![], None, approval.user_fields);
        let encoded = serde_json::to_string(&receipt).unwrap();
        assert!(!encoded.contains("operator-private"));
        assert_eq!(
            serde_json::from_str::<rocketmq_tui_protocol::ProposalReceipt>(&encoded).unwrap(),
            *receipt
        );
    }
}

#[test]
fn approval_only_resolves_pinned_broker_addresses_in_the_local_form() {
    let context = pins();
    let approval = draft(
        "topic.update_perm",
        &[("topic", "Orders"), ("target_type", "broker"), ("target", "b")],
    );
    assert_eq!(
        approval.resolved(&context).unwrap().raw_value("target"),
        Some("127.0.0.1:10921")
    );
    assert_eq!(approval.approval().unwrap().params.get("target"), Some("b"));
    let copy = draft("auth.acl.copy", &[("from_broker", "a"), ("to_broker", "b")]);
    assert_eq!(copy.confirmation("east"), "east");
    let form = copy.resolved(&context).unwrap();
    assert_eq!(form.raw_value("from_broker"), Some("127.0.0.1:10911"));
    assert_eq!(form.raw_value("to_broker"), Some("127.0.0.1:10921"));
}

#[test]
fn editing_cannot_add_a_cluster_to_a_single_broker_draft() {
    let mut proposal = draft("auth.user.delete", &[("broker_name", "a"), ("username", "worker")]);
    let cluster = proposal
        .fields()
        .iter()
        .position(|field| field.name == "cluster_name")
        .unwrap();
    assert!(proposal.edit(cluster, "East").is_err());
    assert!(!proposal.conflicting_targets());
    let form = proposal.resolved(&pins()).unwrap();
    assert_eq!(form.raw_value("broker_addr"), Some("127.0.0.1:10911"));
    assert_eq!(proposal.public().unwrap().get("cluster_name"), None);
}

#[test]
fn only_operator_edits_of_agent_visible_values_count_as_changed() {
    let mut draft = draft("auth.user.create", &[("username", "worker"), ("cluster_name", "East")]);
    let index = |draft: &Draft, name: &str| draft.fields().iter().position(|f| f.name == name).unwrap();
    // A required local field is not a change to the agent's proposal.
    draft.edit(index(&draft, "password"), "operator-private").unwrap();
    assert!(!draft.approval().unwrap().changed);
    draft.edit(index(&draft, "username"), "auditor").unwrap();
    assert!(draft.approval().unwrap().changed);
    draft.edit(index(&draft, "username"), " worker ").unwrap();
    assert!(!draft.approval().unwrap().changed);

    // Defaults filled for omitted fields are not operator edits either.
    let mut defaulted = 0;
    for spec in command_catalog() {
        let Ok(command) = spec.id.parse::<ProposalCommand>() else {
            continue;
        };
        let Ok(params) = ProposalParams::from_fields(command, std::iter::empty()) else {
            continue;
        };
        let draft = Draft::new(&spec, &params);
        defaulted += draft.fields().iter().filter(|f| f.defaulted).count();
        if let Ok(approval) = draft.approval() {
            assert!(!approval.changed, "{}", spec.id);
        }
    }
    assert!(defaulted > 0);
}

#[test]
fn every_dangerous_proposal_is_held_to_the_pinned_cluster_and_masters() {
    use crate::commands::RiskLevel;
    use crate::test_support::{dangerous_params, DANGEROUS_PROPOSALS};

    let dangerous: std::collections::BTreeSet<_> = command_catalog()
        .into_iter()
        .filter(|spec| spec.risk_level == RiskLevel::Dangerous)
        .map(|spec| spec.id)
        .collect();
    let covered: std::collections::BTreeSet<_> = DANGEROUS_PROPOSALS.iter().map(|&(id, _)| id).collect();
    assert_eq!(covered, dangerous, "every Dangerous command needs a proposal row");

    let pins = pins();
    for &(id, fields) in DANGEROUS_PROPOSALS {
        let command: ProposalCommand = id.parse().unwrap();
        Draft::check_scope(&dangerous_params(command, fields, "a", "East"), &pins)
            .unwrap_or_else(|code| panic!("{id}: {code:?}"));
        let mut foreign = 0;
        for (broker, cluster) in [("other", "East"), ("a", "West")] {
            let params = dangerous_params(command, fields, broker, cluster);
            if params.iter().any(|(_, value)| value == "other" || value == "West") {
                foreign += 1;
                assert_eq!(Draft::check_scope(&params, &pins), Err(ErrorCode::OutOfScope), "{id}");
            }
        }
        // Rows without a broker or cluster field are scoped by the pinned
        // NameServer, replica or route instead.
        assert!(
            foreign > 0
                || matches!(
                    id,
                    "namesrv.kv.delete" | "broker.reset_master_flush_offset" | "offset.reset_by_time"
                ),
            "{id}"
        );
    }
}
