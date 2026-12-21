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

use rocketmq_tui_protocol::{ProposalOutcome, ProposalReceipt, ProposalTargetResult};

use super::*;

fn arguments(id: &SessionId) -> Value {
    json!({
        "session_id": id, "request_key": "draft-1", "command": "topic.update",
        "params": {"topic": "Orders", "target_type": "cluster", "write_queue_nums": 12},
        "reason": "private explanation"
    })
}

#[tokio::test]
async fn proposal_tool_has_no_commit_path_and_only_forwards_a_closed_draft_to_the_paired_window() {
    with_adapter(async |client| {
        let listener = Listener::bind("proposal-permissions").unwrap();
        listener.set_pairable(true).unwrap();
        let args = arguments(&listener.info().session_id);
        assert_eq!(
            invoke(client, tool("tui_propose_change", args.clone()))
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotPaired
        );
        let mut window = pair(client, &listener).await;
        for field in ["confirmed", "password", "path", "broker_addr", "unit", "has_unit_sub"] {
            let mut bad = args.clone();
            bad["params"][field] = json!("not-for-the-window");
            assert_eq!(
                invoke(client, tool("tui_propose_change", bad)).await.unwrap_err().code,
                ErrorCode::InvalidArgument
            );
        }
        let mut unsupported = args.clone();
        unsupported["command"] = json!("topic.route");
        let mut execute = args.clone();
        execute.as_object_mut().unwrap().remove("reason");
        for (name, invalid) in [("tui_execute", execute), ("tui_propose_change", unsupported)] {
            assert_eq!(
                invoke(client, tool(name, invalid)).await.unwrap_err().code,
                ErrorCode::NotAllowed
            );
        }
        // The adapter forwards valid drafts once and honors the window's permission check.
        let denied = Failure {
            code: ErrorCode::NotAllowed,
            retry_after_ms: None,
        };
        let (result, request) = tokio::join!(
            invoke(client, tool("tui_propose_change", args.clone())),
            reply(&mut window, Reply::Error(denied.clone()))
        );
        assert_eq!(result.unwrap_err(), denied);
        assert_eq!(json!(request)["arguments"], args);
    })
    .await;
}

#[tokio::test]
async fn proposals_use_one_receipt_for_review_recovery_and_the_operators_final_values() {
    with_adapter(async |client| {
        let listener = Listener::bind("proposal-lifecycle").unwrap();
        listener.set_pairable(true).unwrap();
        let id = &listener.info().session_id;
        let args = arguments(id);
        let mut window = pair_with_permission(client, &listener, Permission::ProposeChange).await;
        let mut pending = execution("e_draft", ExecutionStatus::Proposed, 1);
        pending.proposal = Some(ProposalReceipt::proposed(vec!["target".into()]));
        let (receipt, request) = tokio::join!(
            invoke(client, tool("tui_propose_change", args.clone())),
            reply(&mut window, Reply::TuiProposeChange(pending.clone()))
        );
        assert!(matches!(&request, Request::TuiProposeChange(_)));
        assert_eq!(json!(request)["arguments"], args);
        let receipt = receipt.unwrap();
        assert_eq!(receipt["status"], "proposed");
        assert_eq!(receipt["user_fields"], json!(["target"]));
        assert!(!receipt.to_string().contains("private"));

        let lookup = tool("tui_get_result", json!({"session_id":id,"request_key":"draft-1"}));
        let (recovered, request) =
            tokio::join!(invoke(client, lookup), reply(&mut window, Reply::TuiGetResult(pending)));
        assert!(matches!(request, Request::TuiGetResult(GetResult::ByRequest { .. })));
        assert_eq!(recovered.unwrap(), receipt);

        let mut done = execution("e_draft", ExecutionStatus::Unknown, 3);
        let final_params = json!({"topic":"Orders","target_type":"cluster","target":"East","write_queue_nums":8});
        done.proposal = Some(ProposalReceipt::executed(
            rocketmq_tui_protocol::ProposalParams::try_from(
                serde_json::from_value::<rocketmq_tui_protocol::TopicProposalParams>(final_params.clone()).unwrap(),
            )
            .unwrap(),
            true,
            vec![ProposalTargetResult {
                broker_name: "broker-a".into(),
                result: ProposalOutcome::Unknown,
            }],
            None,
            vec![],
        ));
        let lookup = tool(
            "tui_get_result",
            json!({"session_id":id,"execution_id":"e_draft","after_seq":1}),
        );
        let (result, request) = tokio::join!(
            invoke(client, lookup),
            reply(&mut window, Reply::TuiGetResult(done.clone()))
        );
        assert!(matches!(request, Request::TuiGetResult(GetResult::ByExecution { .. })));
        let result = result.unwrap();
        assert_eq!(result["execution_id"], receipt["execution_id"]);
        assert_eq!(result["status"], "unknown");
        assert_eq!(result["params_changed"], true);
        assert_eq!(result["executed_by"], "user");
        assert_eq!(result["final_params"], final_params);
        assert_eq!(
            result["targets"],
            json!([{"broker_name":"broker-a","result":"unknown"}])
        );
        assert!(!result.to_string().contains("private"));
        let (replay, request) = tokio::join!(
            invoke(client, tool("tui_propose_change", args)),
            reply(&mut window, Reply::TuiProposeChange(done))
        );
        assert!(matches!(request, Request::TuiProposeChange(_)));
        assert_eq!(replay.unwrap(), result);
    })
    .await;
}

#[tokio::test]
async fn busy_drafts_return_once_and_cancellation_stays_with_the_selected_window() {
    with_adapter(async |client| {
        let listener = Listener::bind("proposal-withdrawal").unwrap();
        listener.set_pairable(true).unwrap();
        let id = &listener.info().session_id;
        let mut window = pair_with_permission(client, &listener, Permission::ProposeChange).await;

        let refused = Failure {
            code: ErrorCode::UserBusy,
            retry_after_ms: Some(1),
        };
        let (busy, request) = tokio::join!(
            invoke(client, tool("tui_propose_change", arguments(id))),
            reply(&mut window, Reply::Error(refused.clone()))
        );
        assert_eq!(busy.unwrap_err(), refused);
        assert!(matches!(request, Request::TuiProposeChange(_)));

        let mut withdrawn = execution("e_draft", ExecutionStatus::Withdrawn, 2);
        withdrawn.proposal = Some(ProposalReceipt::proposed(vec!["target".into()]));
        for _ in 0..2 {
            let (result, request) = tokio::join!(
                invoke(
                    client,
                    tool("tui_cancel", json!({"session_id":id,"execution_id":"e_draft"}))
                ),
                reply(&mut window, Reply::TuiCancel(withdrawn.clone()))
            );
            assert!(matches!(request, Request::TuiCancel(c) if c.execution_id.as_str() == "e_draft"));
            assert_eq!(result.unwrap(), json!(withdrawn));
        }

        let denied = Failure {
            code: ErrorCode::NotAllowed,
            retry_after_ms: None,
        };
        let (result, request) = tokio::join!(
            invoke(
                client,
                tool("tui_cancel", json!({"session_id":id,"execution_id":"e_running"}))
            ),
            reply(&mut window, Reply::Error(denied.clone()))
        );
        assert!(matches!(request, Request::TuiCancel(c) if c.execution_id.as_str() == "e_running"));
        assert_eq!(result.unwrap_err(), denied);
    })
    .await;
}

#[tokio::test]
async fn trial_drafts_forward_only_public_fields_and_recover_the_same_receipt() {
    with_adapter(async |client| {
        let listener = Listener::bind("trial-drafts").unwrap();
        listener.set_pairable(true).unwrap();
        let id = &listener.info().session_id;
        let mut window = pair_with_permission(client, &listener, Permission::ProposeChange).await;
        let args = json!({"session_id":id, "request_key":"new-user", "command":"auth.user.create",
            "params":{"broker_name":"a","username":"alice"}, "reason":"Review this account"});
        for (command, key) in [
            ("auth.user.create", "password"),
            ("auth.user.update", "password"),
            ("export.metadata_rocksdb", "path"),
            ("export.metrics", "output_path"),
            ("producer.send_message", "body"),
            ("broker.config.update_apply", "entries"),
            ("controller.elect_master", "controller_address"),
            ("auth.user.create", "broker_addr"),
        ] {
            let mut local = args.clone();
            local["command"] = json!(command);
            local["params"] = json!({(key):"private-operator-input"});
            let failure = invoke(client, tool("tui_propose_change", local)).await.unwrap_err();
            assert_eq!(failure.code, ErrorCode::InvalidArgument);
        }
        let mut pending = execution("e_auth", ExecutionStatus::Proposed, 1);
        pending.proposal = Some(ProposalReceipt::proposed(vec!["password".into()]));
        let (accepted, sent) = tokio::join!(
            invoke(client, tool("tui_propose_change", args.clone())),
            reply(&mut window, Reply::TuiProposeChange(pending))
        );
        assert_eq!(json!(sent)["arguments"], args);
        let accepted = accepted.unwrap();
        assert_eq!(accepted["user_fields"], json!(["password"]));
        let mut done = execution("e_auth", ExecutionStatus::Succeeded, 2);
        let published = rocketmq_tui_protocol::ProposalParams::from_fields(
            rocketmq_tui_protocol::ProposalCommand::AuthUserCreate,
            [("broker_name".into(), "a".into()), ("username".into(), "bob".into())],
        )
        .unwrap();
        done.proposal = Some(ProposalReceipt::executed(
            published,
            true,
            vec![ProposalTargetResult {
                broker_name: "a".into(),
                result: ProposalOutcome::Applied,
            }],
            None,
            vec!["password".into()],
        ));
        let (receipt, request) = tokio::join!(
            invoke(
                client,
                tool("tui_get_result", json!({"session_id":id,"request_key":"new-user"}))
            ),
            reply(&mut window, Reply::TuiGetResult(done))
        );
        assert!(matches!(request, Request::TuiGetResult(_)));
        let receipt = receipt.unwrap();
        assert_eq!(receipt["execution_id"], accepted["execution_id"]);
        assert_eq!(receipt["executed_by"], "user");
        assert_eq!(receipt["proposal_command"], "auth.user.create");
        assert_eq!(receipt["params_changed"], true);
        assert_eq!(receipt["user_fields"], json!(["password"]));
        assert_eq!(receipt["final_params"], json!({"broker_name":"a","username":"bob"}));
        assert!(!receipt.to_string().contains("private-operator-input"));
    })
    .await;
}
