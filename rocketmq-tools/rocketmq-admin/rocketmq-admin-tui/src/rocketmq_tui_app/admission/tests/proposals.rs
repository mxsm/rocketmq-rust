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

use super::rendering::paint;
use super::*;
use rocketmq_tui_protocol::limits::PROPOSAL_TIMEOUT;
use rocketmq_tui_protocol::{Permission, ProposalCommand, ProposalTarget, ProposeChange, TopicProposalParams};

fn draft(id: &SessionId, key: &str) -> ProposeChange {
    ProposeChange {
        session_id: id.clone(),
        request_key: key.to_owned().try_into().unwrap(),
        command: ProposalCommand::TopicUpdate,
        params: TopicProposalParams {
            topic: Some("Orders".into()),
            target: Some("East".into()),
            target_type: Some(ProposalTarget::Cluster),
            read_queue_nums: Some(12),
            ..Default::default()
        }
        .try_into()
        .unwrap(),
        reason: "Review read queues".into(),
    }
}

#[test]
fn proposals_require_a_separately_drawn_grant_and_cannot_start_work_over_ipc() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            assert_eq!(
                app.admit(grant, Request::TuiProposeChange(draft(&id, "a"))),
                Err(failure(ErrorCode::NotAllowed))
            );
            assert!(app.agent.change.is_none());
        })
        .await;
        let (facade, other) = local().await;
        paired_with(facade, Permission::ProposeChange, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.apply_action(Action::SearchChanged("consumer.progress".into()));
            app.state.form.set_value("consumer_group", "manual".into());
            app.state.set_focus(FocusArea::Args);
            let original = app.state.form.clone();
            let mut change = draft(&id, "a");
            let mut fields = change.params.topic_params().unwrap();
            fields.topic = Some("TBW102".into());
            change.params = fields.clone().try_into().unwrap();
            assert_eq!(
                app.admit(grant.clone(), Request::TuiProposeChange(change.clone())),
                Err(failure(ErrorCode::NotAllowed))
            );
            fields.topic = Some("Orders".into());
            fields.target = Some("West".into());
            change.params = fields.clone().try_into().unwrap();
            assert_eq!(
                app.admit(grant.clone(), Request::TuiProposeChange(change.clone())),
                Err(failure(ErrorCode::OutOfScope))
            );
            fields.target = None;
            change.params = fields.try_into().unwrap();
            let request = Request::TuiProposeChange(change.clone());
            let first = outcome(app.admit(grant.clone(), request.clone()).unwrap());
            assert_eq!(first.status, ExecutionStatus::Proposed);
            assert_eq!(
                serde_json::to_value(&first).unwrap()["user_fields"],
                serde_json::json!(["target"])
            );
            assert_eq!(outcome(app.admit(grant.clone(), request).unwrap()), first);
            change.reason.push('!');
            assert_eq!(
                app.admit(grant.clone(), Request::TuiProposeChange(change)),
                Err(failure(ErrorCode::KeyConflict))
            );
            assert_eq!(
                app.admit(grant.clone(), query(&id, "a", None)),
                Err(failure(ErrorCode::KeyConflict))
            );
            assert!(paint(&mut app, 120, 30).contains("Proposals (1)"));
            assert!(!app.state.agent.as_ref().unwrap().open);
            app.handle_key_event(KeyCode::F(12).into());
            assert!(paint(&mut app, 120, 30).contains("Review read queues"));
            app.handle_key_event(KeyCode::F(7).into());
            app.handle_key_event(KeyCode::Enter.into());
            assert!(app.agent.change.is_none());
            let withdrawn = outcome(app.admit(grant.clone(), cancel(&id, &first)).unwrap());
            assert_eq!(withdrawn.status, ExecutionStatus::Withdrawn);
            assert_eq!(outcome(app.admit(grant, cancel(&id, &first)).unwrap()), withdrawn);
            assert!(!app.state.agent.as_ref().unwrap().open);
            // The user still sees the withdrawn review until the next frame.
            app.handle_key_event(KeyCode::F(5).into());
            assert_eq!(app.state.form, original);
            assert!(app.running_task.is_none() && app.command_tasks.is_empty());
        })
        .await;
        for listener in [listener, other] {
            assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(listener.poll_accept(cx).is_pending())).await);
        }
    });
}

#[test]
fn pending_changes_are_bounded_and_expiry_closes_only_the_matching_review() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired_with(facade, Permission::ProposeChange, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            for key in ["a", "b", "c"] {
                app.admit(grant.clone(), Request::TuiProposeChange(draft(&id, key)))
                    .unwrap();
            }
            assert_eq!(
                app.admit(grant.clone(), Request::TuiProposeChange(draft(&id, "d"))),
                Err(failure(ErrorCode::Backpressure))
            );
            app.handle_key_event(KeyCode::F(12).into());
            paint(&mut app, 120, 30);
            app.handle_key_event(KeyCode::F(6).into());
            paint(&mut app, 120, 30);
            app.handle_key_event(KeyCode::F(9).into());
            assert_eq!(
                outcome(app.admit(grant.clone(), lookup(&id, "b")).unwrap()).status,
                ExecutionStatus::Rejected
            );
            paint(&mut app, 120, 30);
            app.handle_key_event(KeyCode::F(12).into());
            assert!(app.state.agent.as_ref().unwrap().open);
            app.poll_proposals(Instant::now() + PROPOSAL_TIMEOUT);
            assert!(!app.state.agent.as_ref().unwrap().open);
            assert_eq!(
                outcome(app.admit(grant.clone(), lookup(&id, "a")).unwrap()).status,
                ExecutionStatus::Expired
            );
            assert_eq!(
                outcome(app.admit(grant, lookup(&id, "c")).unwrap()).status,
                ExecutionStatus::Expired
            );
            assert!(app.agent.change.is_none());
        })
        .await;
    });
}

#[test]
fn query_churn_never_evicts_a_pending_proposal_and_its_key_remains_reserved() {
    use rocketmq_tui_protocol::limits::{MAX_RESULTS, RESULT_TTL};
    let id = SessionId::from_bytes([3; 16]);
    let mut ledger = Ledger::default();
    let now = Instant::now();
    let change = draft(&id, "keep");
    let receipt = ledger.propose(change.clone(), Vec::new(), 1, now).unwrap();
    for n in 2..(MAX_RESULTS as u64 + 5) {
        let Request::TuiExecute(request) = query(&id, &format!("query-{n}"), Some("East")) else {
            unreachable!()
        };
        ledger.start(request, n, now).unwrap();
        ledger.finish(n, QueryTerminalEvent::TimedOut, now).unwrap();
    }
    assert_eq!(ledger.propose(change.clone(), Vec::new(), 32, now).unwrap(), receipt);
    ledger.reject(1, now);
    assert_eq!(
        ledger.propose(change, Vec::new(), 33, now + RESULT_TTL),
        Err(ErrorCode::ResultExpired)
    );
}

#[test]
fn a_confirmed_change_is_not_cancellable_and_returns_only_approved_values_and_outcomes() {
    use rocketmq_admin_core::core::topic::{TopicBrokerResult, TopicUpdateOutcome, TopicUpdateReport, TopicUpdateStep};
    let id = SessionId::from_bytes([1; 16]);
    let request = draft(&id, "a");
    let mut ledger = Ledger::default();
    let now = Instant::now();
    let abandoned = draft(&id, "stopped");
    let early = ledger.propose(abandoned.clone(), Vec::new(), 6, now).unwrap();
    assert!(ledger.confirm_change(6, approved(abandoned.params), now));
    ledger.stopped_before_send(6, now);
    ledger.finish_change(6, None, now);
    assert_eq!(
        ledger.by_id(&early.execution_id, now).unwrap().status,
        ExecutionStatus::Rejected
    );
    let first = ledger.propose(request.clone(), Vec::new(), 7, now).unwrap();
    let mut edited = request.params.topic_params().unwrap();
    edited.read_queue_nums = Some(9);
    let edited = crate::agent::draft::Approval {
        changed: true,
        ..approved(edited.try_into().unwrap())
    };
    assert!(ledger.confirm_change(7, edited, now));
    assert_eq!(ledger.withdraw(&first.execution_id, now), Err(ErrorCode::NotAllowed));
    ledger.expire_proposals(now + PROPOSAL_TIMEOUT);
    let report = TopicUpdateReport {
        topic: "Orders".into(),
        brokers: vec![TopicBrokerResult {
            broker: "master".into(),
            result: TopicUpdateStep {
                outcome: TopicUpdateOutcome::Unknown,
                detail: "private transport detail",
            },
        }],
        order: None,
    };
    ledger.finish_change(7, Some(&report), now);
    ledger.reject(7, now);
    let result = ledger.propose(request, Vec::new(), 8, now).unwrap();
    assert_eq!(result.status, ExecutionStatus::Unknown);
    assert_eq!(result.execution_id, first.execution_id);
    let json = serde_json::to_value(&result).unwrap();
    assert_eq!(json["executed_by"], "user");
    assert_eq!(json["params_changed"], true);
    assert_eq!(json["final_params"]["read_queue_nums"], 9);
    assert_eq!(json["targets"][0]["result"], "unknown");
    assert!(!json.to_string().contains("private transport detail"));
    assert!(!json.to_string().contains("Review read queues"));
}

fn approved(params: rocketmq_tui_protocol::ProposalParams) -> crate::agent::draft::Approval {
    crate::agent::draft::Approval {
        params,
        user_fields: Vec::new(),
        changed: false,
    }
}

#[test]
fn user_creation_needs_trial_and_proposal_permission_and_a_local_password() {
    run_local_test(async {
        for (trial, permission) in [
            (false, Permission::ProposeChange),
            (true, Permission::QueryOnly),
            (true, Permission::ProposeChange),
        ] {
            let (facade, listener) = local().await;
            paired_with_trial(facade, permission, trial, async |mut app, mut client, id| {
                let grant = grant(&mut app, &mut client, &id).await;
                let mut draft = draft(&id, "trial");
                draft.command = "auth.user.create".parse().unwrap();
                draft.params = rocketmq_tui_protocol::ProposalParams::from_fields(
                    draft.command,
                    [
                        ("username".into(), "worker".into()),
                        ("cluster_name".into(), "East".into()),
                    ],
                )
                .unwrap();
                let response = app.admit(grant, Request::TuiProposeChange(draft));
                if trial && permission == Permission::ProposeChange {
                    let receipt = outcome(response.unwrap());
                    assert_eq!(receipt.status, ExecutionStatus::Proposed);
                    assert_eq!(
                        serde_json::to_value(&receipt).unwrap()["user_fields"],
                        serde_json::json!(["password"])
                    );
                    app.open_proposal(None);
                    assert!(paint(&mut app, 120, 30).contains("auth.user.create"));
                    app.handle_key_event(KeyCode::F(5).into());
                    assert!(paint(&mut app, 120, 30).contains("Complete password"));
                } else {
                    assert_eq!(response, Err(failure(ErrorCode::NotAllowed)));
                }
                assert!(app.agent.change.is_none());
            })
            .await;
            drop(listener);
        }
    });
}

#[test]
fn dangerous_proposals_need_both_grants_and_cannot_skip_local_review() {
    use crate::test_support::{dangerous_params, DANGEROUS_PROPOSALS};
    run_local_test(async {
        for (trial, permission) in [
            (false, Permission::ProposeChange),
            (true, Permission::QueryOnly),
            (true, Permission::ProposeChange),
        ] {
            let (facade, listener) = local().await;
            paired_with_trial(facade, permission, trial, async |mut app, mut client, id| {
                let session = grant(&mut app, &mut client, &id).await;
                for (index, &(command, fields)) in DANGEROUS_PROPOSALS.iter().enumerate() {
                    let proposer = session.clone();
                    let mut change = draft(&id, &format!("dangerous-{index}"));
                    change.command = command.parse().unwrap();
                    change.params = dangerous_params(change.command, fields, "master", "East");
                    let response = app.admit(proposer, Request::TuiProposeChange(change));
                    if trial && permission == Permission::ProposeChange {
                        let receipt = outcome(response.unwrap());
                        assert_eq!(receipt.status, ExecutionStatus::Proposed, "{command}");
                        app.open_proposal(None);
                        let panel = paint(&mut app, 120, 30);
                        assert!(panel.contains("DANGER") && panel.contains(command), "{command}");
                        // Neither approval key of other panels nor Enter can
                        // start a dangerous change before F5 and the typed word.
                        app.handle_key_event(KeyCode::F(7).into());
                        app.handle_key_event(KeyCode::Enter.into());
                        assert!(app.agent.change.is_none(), "{command}");
                        app.handle_key_event(KeyCode::Esc.into());
                        // Withdraw it so the next row stays within the pending limit.
                        let canceller = session.clone();
                        let cancel = Request::TuiCancel(rocketmq_tui_protocol::Cancel {
                            session_id: id.clone(),
                            execution_id: receipt.execution_id.clone(),
                        });
                        assert!(app.admit(canceller, cancel).is_ok(), "{command}");
                    } else {
                        assert_eq!(response, Err(failure(ErrorCode::NotAllowed)), "{command}");
                    }
                    assert!(app.agent.change.is_none(), "{command}");
                    assert!(app.running_task.is_none() && app.command_tasks.is_empty(), "{command}");
                }
            })
            .await;
            assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(listener.poll_accept(cx).is_pending())).await);
        }
    });
}

#[test]
fn revoking_the_pairing_drops_open_and_pending_proposals() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired_with_trial(
            facade,
            Permission::ProposeChange,
            true,
            async |mut app, mut client, id| {
                for key in ["first", "second"] {
                    let proposer = grant(&mut app, &mut client, &id).await;
                    let receipt = outcome(app.admit(proposer, Request::TuiProposeChange(draft(&id, key))).unwrap());
                    assert_eq!(receipt.status, ExecutionStatus::Proposed);
                }
                app.open_proposal(None);
                assert!(app.state.agent.as_ref().is_some_and(|panel| panel.proposal.is_some()));
                app.handle_key_event(KeyCode::F(8).into());
                assert!(client.receive().await.is_err());
                app.refresh_agent();
                assert!(app.agent.connection.is_none());
                assert!(app.agent.change.is_none());
                assert!(app
                    .state
                    .agent
                    .as_ref()
                    .is_none_or(|panel| panel.proposal.is_none() && panel.pending_changes == 0));
                assert!(app.running_task.is_none() && app.command_tasks.is_empty());
            },
        )
        .await;
        drop(listener);
    });
}
