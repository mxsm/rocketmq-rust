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

//! Bounded, read-only detail of a local terminal event or unfinished accepted request.

use gpui::{
    App, Context, InteractiveElement as _, IntoElement, ParentElement as _, Render, SharedString, Styled as _, Task,
    Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::scroll::ScrollableElement as _;
use rocketmq_dashboard_common::{AuditAcceptedOperation, AuditAction, AuditEvent};

use super::audit_presentation::{
    action_key, actor_label, consumer_field_label, environment_label, outcome_badge, resource_label, timestamp,
    topic_field_label,
};
use crate::{
    components::{
        figures::{fact, section},
        states::{self, NoticeTone},
        table_columns,
    },
    i18n::{tr, tr_format},
    services::{AppServices, audit::AuditReadAccess},
    theme::ActivePalette as _,
};
#[cfg(test)]
use gpui::ClipboardItem;

#[derive(Clone)]
pub(super) enum AuditRecord {
    Terminal(AuditEvent),
    Pending(AuditAcceptedOperation),
}

pub(super) struct AuditDetail {
    pub record: Option<AuditRecord>,
    services: AppServices,
    access: AuditReadAccess,
    session_owner: Option<crate::services::SessionState>,
    revision: u64,
    access_task: Option<Task<()>>,
}

impl AuditDetail {
    pub fn new(record: AuditRecord, services: AppServices, access: AuditReadAccess) -> Self {
        let session_owner = services.current_session();
        let revision = services.connection_state().config.revision;
        Self {
            record: Some(record),
            services,
            access,
            session_owner,
            revision,
            access_task: None,
        }
    }

    fn access_is_current(&self) -> bool {
        self.services
            .audit_read_access()
            .is_ok_and(|access| access == self.access)
    }

    #[cfg(test)]
    pub(super) fn take_access_task_for_test(&mut self) -> Option<Task<()>> {
        self.access_task.take()
    }
}

impl AuditRecord {
    pub fn operation(&self) -> &AuditAcceptedOperation {
        match self {
            Self::Terminal(event) => &event.operation,
            Self::Pending(operation) => operation,
        }
    }

    /// The operations of one batch share a request ID. A record also has its own event ID.
    pub fn key(&self) -> (Option<u64>, String) {
        let event = match self {
            Self::Terminal(event) => Some(event.event_id),
            Self::Pending(_) => None,
        };
        (event, self.operation().context.request_id.clone())
    }
}

struct TargetCountProjection {
    label: &'static str,
    selector: &'static str,
    value: String,
}

fn target_count_projection(event: &AuditEvent) -> TargetCountProjection {
    if event.operation.action == AuditAction::SessionRevokeAll {
        return TargetCountProjection {
            label: "Session revocations",
            selector: "audit-session-target-facts",
            value: tr_format!(
                "%{confirmed} confirmed · %{unconfirmed} unconfirmed",
                confirmed = event.facts.applied_targets,
                unconfirmed = event.facts.unconfirmed_targets
            ),
        };
    }
    let broker_unit = event.operation.action == AuditAction::BrokerUpdated
        || (matches!(
            event.operation.action,
            AuditAction::ConsumerCreated | AuditAction::ConsumerUpdated | AuditAction::ConsumerDeleted
        ) && event.facts.consumer_cleanup.is_some());
    // Older Consumer totals may combine Broker writes and cleanup steps. Missing unit evidence
    // must not relabel those stored totals, or generic queue/message counts, as Broker counts.
    let (label, selector) = if broker_unit {
        ("Broker targets", "audit-broker-target-facts")
    } else {
        ("Recorded targets (unit unspecified)", "audit-recorded-target-facts")
    };
    TargetCountProjection {
        label,
        selector,
        value: tr_format!(
            "%{applied} applied · %{unconfirmed} unconfirmed",
            applied = event.facts.applied_targets,
            unconfirmed = event.facts.unconfirmed_targets
        ),
    }
}

fn render_target_counts(event: &AuditEvent, cx: &App) -> gpui::Div {
    let projection = target_count_projection(event);
    fact(tr(projection.label), projection.value, cx).debug_selector(move || projection.selector.into())
}

/// A fact whose value is an element.
fn fact_with(label: &'static str, value: impl IntoElement, cx: &App) -> gpui::Div {
    div()
        .w_full()
        .min_w_0()
        .flex()
        .items_center()
        .gap_3()
        .text_sm()
        .child(
            div()
                .w(px(180.))
                .flex_none()
                .text_color(cx.palette().secondary_text)
                .child(tr(label)),
        )
        .child(div().flex_1().min_w_0().child(value))
}

fn group(title: &'static str, cx: &App) -> gpui::Div {
    div()
        .w_full()
        .flex()
        .flex_col()
        .gap_2()
        .child(section(tr(title), None::<gpui::Div>, cx))
}

/// What a person has to check about this record.
fn advice(record: &AuditRecord) -> Vec<&'static str> {
    let AuditRecord::Terminal(event) = record else {
        return vec![
            "No result was recorded. The operation can have taken effect. Check its target on the server before you repeat it.",
        ];
    };
    let mut advice = Vec::new();
    if event.facts.unconfirmed_targets > 0
        || event
            .facts
            .consumer_cleanup
            .as_ref()
            .is_some_and(|cleanup| cleanup.unconfirmed_steps > 0)
    {
        advice.push("A part of this operation got no answer. Check its target on the server before you repeat it.");
    }
    if event.facts.refresh_failed {
        advice.push("The operation finished, but the Dashboard could not read the new state afterwards.");
    }
    advice
}

impl AuditDetail {
    fn copy_request_id(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.access_is_current() {
            self.record = None;
            cx.notify();
            return;
        }
        if let Some(record) = &self.record {
            self.access_task = Some(crate::components::protected_action::copy(
                self.services.clone(),
                self.session_owner.clone(),
                self.revision,
                record.operation().context.request_id.clone(),
                window,
                cx,
            ));
        }
    }

    fn render_operation(&self, operation: &AuditAcceptedOperation, cx: &mut Context<Self>) -> gpui::Div {
        let owner = cx.weak_entity();
        let request = table_columns::identifier(
            "audit-copy-request-id",
            operation.context.request_id.clone(),
            move |_, window, cx| {
                let _ = owner.update(cx, |detail, cx| detail.copy_request_id(window, cx));
            },
        );
        let fields = |labels: Vec<&'static str>| SharedString::from(labels.join(", "));
        group("Operation", cx)
            .child(fact(tr("Action type"), tr(action_key(operation.action)), cx))
            .child(fact(tr("Target"), resource_label(&operation.context.resource), cx))
            .child(fact(tr("Actor"), actor_label(&operation.context.actor), cx))
            .child(fact(
                tr("Environment"),
                environment_label(&self.services, &operation.context.environment_id),
                cx,
            ))
            .child(fact(
                tr("Accepted (UTC)"),
                timestamp(operation.accepted_at_epoch_ms),
                cx,
            ))
            .child(fact_with("Request ID", request, cx))
            .child(fact(
                tr("Configuration revision"),
                operation.context.configuration_revision.to_string(),
                cx,
            ))
            .when(!operation.topic_fields.is_empty(), |body| {
                let labels = operation.topic_fields.iter().copied().map(topic_field_label).collect();
                body.child(fact(tr("Requested Topic fields"), fields(labels), cx))
            })
            .when(!operation.consumer_fields.is_empty(), |body| {
                let labels = operation
                    .consumer_fields
                    .iter()
                    .copied()
                    .map(consumer_field_label)
                    .collect();
                body.child(
                    fact(tr("Requested consumer group fields"), fields(labels), cx)
                        .debug_selector(|| "audit-consumer-field-facts".into()),
                )
            })
    }

    fn render_result(event: &AuditEvent, cx: &App) -> gpui::Div {
        group("Result", cx)
            .child(fact_with(
                "Outcome",
                div().flex().child(outcome_badge(event.outcome, cx)),
                cx,
            ))
            .child(fact(tr("Recorded (UTC)"), timestamp(event.timestamp_epoch_ms), cx))
            .child(render_target_counts(event, cx))
            .children(event.facts.consumer_cleanup.as_ref().map(|cleanup| {
                fact(
                    tr("Internal Topic cleanup steps"),
                    tr_format!(
                        "%{applied} applied · %{failed} failed · %{unconfirmed} unconfirmed",
                        applied = cleanup.applied_steps,
                        failed = cleanup.failed_steps,
                        unconfirmed = cleanup.unconfirmed_steps,
                    ),
                    cx,
                )
                .debug_selector(|| "audit-consumer-cleanup-facts".into())
            }))
            .child(fact(
                tr("Read afterwards"),
                tr(if event.facts.refresh_failed {
                    "Failed"
                } else {
                    "No failure recorded"
                }),
                cx,
            ))
            .children(
                event
                    .facts
                    .failure_code
                    .map(|code| fact(tr("Failure category"), format!("{code:?}"), cx)),
            )
            .children(
                event
                    .facts
                    .authenticated_actor
                    .as_ref()
                    .map(|actor| fact(tr("Authenticated actor"), actor_label(actor), cx)),
            )
            .child(fact(tr("Event ID"), event.event_id.to_string(), cx))
    }
}

impl Render for AuditDetail {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.access_is_current() {
            self.record = None;
            return states::empty_state(
                tr("Audit access changed"),
                tr("Close this record and search again."),
                cx,
            )
            .debug_selector(|| "audit-detail-access-changed".into())
            .into_any_element();
        }
        let Some(record) = self.record.as_ref() else {
            return div().into_any_element();
        };
        let content = div()
            .debug_selector(|| "audit-detail".into())
            .w_full()
            .min_w_0()
            .p_4()
            .flex()
            .flex_col()
            .gap_4()
            .children(
                advice(record)
                    .into_iter()
                    .map(|text| states::notice(NoticeTone::Warning, tr(text), cx)),
            )
            .children(match record {
                AuditRecord::Terminal(event) => Some(Self::render_result(event, cx)),
                AuditRecord::Pending(_) => None,
            })
            .child(self.render_operation(record.operation(), cx));
        div()
            .size_full()
            .child(div().size_full().overflow_y_scrollbar().child(content))
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use gpui::{AppContext as _, Entity, point, size};
    use gpui_component::Root;
    use rocketmq_dashboard_common::AuditConsumerCleanupFacts;

    use super::*;

    fn legacy_delete() -> AuditEvent {
        serde_json::from_value(serde_json::json!({
            "eventId": 7,
            "operation": {
                "context": {
                    "environmentId": "env-a", "configurationRevision": 1,
                    "requestId": "legacy-consumer-delete",
                    "actor": { "kind": "local_desktop" },
                    "resource": { "kind": "consumer_group", "identity": "orders" }
                },
                "action": "consumer_deleted", "acceptedAtEpochMs": 1000
            },
            "outcome": "partial", "timestampEpochMs": 2000,
            "facts": { "appliedTargets": 3, "unconfirmedTargets": 2,
                "refreshFailed": false, "failureCode": null }
        }))
        .unwrap()
    }

    struct CountPreview {
        event: AuditEvent,
    }
    impl Render for CountPreview {
        fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            render_target_counts(&self.event, cx)
        }
    }

    #[gpui::test]
    fn legacy_and_separated_consumer_counts_render_without_inventing_broker_units(cx: &mut gpui::TestAppContext) {
        let legacy = legacy_delete();
        assert!(legacy.facts.consumer_cleanup.is_none());
        let projection = target_count_projection(&legacy);
        assert_eq!(projection.label, "Recorded targets (unit unspecified)");
        assert_eq!(projection.value, "3 applied · 2 unconfirmed");
        cx.update(gpui_component::init);
        let capture = std::rc::Rc::new(std::cell::RefCell::new(None));
        let captured = capture.clone();
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let preview = cx.new(|_| CountPreview { event: legacy });
            captured.replace(Some(preview.clone()));
            Root::new(preview, window, cx)
        });
        let preview: Entity<CountPreview> = capture.borrow_mut().take().unwrap();
        let viewport = size(px(960.), px(640.));
        cx.simulate_resize(viewport);
        cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
        let legacy_bounds = cx.debug_bounds("audit-recorded-target-facts").unwrap();
        assert!(legacy_bounds.size.height > px(20.) && legacy_bounds.right() <= viewport.width);
        let mut separated = legacy_delete();
        separated.facts.applied_targets = 1;
        separated.facts.unconfirmed_targets = 1;
        separated.facts.consumer_cleanup = Some(AuditConsumerCleanupFacts {
            applied_steps: 2,
            failed_steps: 0,
            unconfirmed_steps: 1,
        });
        let projection = target_count_projection(&separated);
        assert_eq!(projection.label, "Broker targets");
        assert_eq!(projection.value, "1 applied · 1 unconfirmed");
        assert_eq!(separated.facts.consumer_cleanup.as_ref().unwrap().applied_steps, 2);
        cx.update(|_, app| {
            preview.update(app, |preview, cx| {
                preview.event = separated;
                cx.notify();
            })
        });
        cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
        let broker_bounds = cx.debug_bounds("audit-broker-target-facts").unwrap();
        assert!(broker_bounds.size.height > px(20.) && broker_bounds.right() <= viewport.width);
    }

    #[test]
    fn generic_queue_counts_preserve_their_numbers_without_a_broker_unit() {
        let mut event = legacy_delete();
        event.operation.action = AuditAction::ConsumerOffsetReset;
        event.facts.applied_targets = 23;
        event.facts.unconfirmed_targets = 4;
        let projection = target_count_projection(&event);
        assert_eq!(projection.label, "Recorded targets (unit unspecified)");
        assert_eq!(projection.value, "23 applied · 4 unconfirmed");
        event.operation.action = AuditAction::BrokerUpdated;
        event.facts.applied_targets = 1;
        event.facts.unconfirmed_targets = 0;
        let projection = target_count_projection(&event);
        assert_eq!(projection.label, "Broker targets");
        assert_eq!(projection.value, "1 applied · 0 unconfirmed");
    }

    #[gpui::test]
    fn detail_render_and_previously_rendered_copy_recheck_live_read_authority(cx: &mut gpui::TestAppContext) {
        use crate::features::audit::tests::Fixture;

        let fixture = Fixture::new(true);
        fixture.sign_in("operator", "test-password").unwrap();
        let services = fixture.services.clone();
        let access = services.audit_read_access().unwrap();
        cx.update(gpui_component::init);
        let capture = std::rc::Rc::new(std::cell::RefCell::new(None));
        let captured = capture.clone();
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let detail = cx.new(|_| AuditDetail::new(AuditRecord::Terminal(legacy_delete()), services, access));
            captured.replace(Some(detail.clone()));
            Root::new(detail, window, cx)
        });
        let detail: Entity<AuditDetail> = capture.borrow_mut().take().unwrap();
        let viewport = size(px(960.), px(640.));
        cx.simulate_resize(viewport);
        cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
        let copy = cx.debug_bounds("audit-copy-request-id").unwrap();
        cx.simulate_click(copy.center(), gpui::Modifiers::default());
        let copy_task = cx.update(|_, app| detail.update(app, |detail, _| detail.access_task.take().unwrap()));
        cx.background_executor.allow_parking();
        cx.background_executor.block_test(copy_task);
        assert_eq!(
            cx.update(|_, app| app.read_from_clipboard().and_then(|item| item.text())),
            Some("legacy-consumer-delete".into())
        );
        cx.update(|_, app| app.write_to_clipboard(ClipboardItem::new_string("unchanged".into())));
        fixture.auth.sign_out();
        // Do not redraw: the old frame still owns this actual Copy handler.
        cx.simulate_click(copy.center(), gpui::Modifiers::default());
        assert_eq!(
            cx.update(|_, app| app.read_from_clipboard().and_then(|item| item.text())),
            Some("unchanged".into())
        );
        assert!(cx.read(|app| detail.read(app).record.is_none()));

        fixture.sign_in("operator", "test-password").unwrap();
        let access = fixture.services.audit_read_access().unwrap();
        cx.update(|_, app| {
            detail.update(app, |detail, cx| {
                *detail = AuditDetail::new(AuditRecord::Terminal(legacy_delete()), fixture.services.clone(), access);
                cx.notify();
            })
        });
        cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
        assert!(cx.read(|app| detail.read(app).record.is_some()));
        fixture.auth.sign_out();
        cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
        assert!(cx.read(|app| detail.read(app).record.is_none()));
        assert!(cx.debug_bounds("audit-detail-access-changed").is_some());
        fixture.runtime.shutdown_runtime_blocking().unwrap();
    }
}
