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
use crate::services::messages::test_support::{FakeMessageBackend, page, row};
use crate::theme::ActivePalette as _;
use gpui::{Focusable as _, Modifiers, Render, Styled as _, point, size};
use gpui_component::Root;
use rocketmq_dashboard_common::{
    MessageConsumeCode, MessageConsumeReceipt, MessagePageExtent, MessagePayload, MessageSearchPage,
};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, sync::Arc};

struct Harness {
    messages: Entity<MessagesView>,
}
impl Render for Harness {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .child(self.messages.clone())
            .children(Root::render_sheet_layer(window, cx))
            .children(Root::render_dialog_layer(window, cx))
    }
}
fn draw(root: &Entity<Root>, cx: &mut gpui::VisualTestContext) {
    cx.run_until_parked();
    for _ in 0..2 {
        cx.draw(point(px(0.), px(0.)), size(px(1440.), px(900.)), |_, _| root.clone());
    }
}
fn click(cx: &mut gpui::VisualTestContext, selector: &'static str) {
    let bounds = cx
        .debug_bounds(selector)
        .unwrap_or_else(|| panic!("missing control {selector}"));
    cx.simulate_click(bounds.center(), Modifiers::default());
    cx.run_until_parked();
}
fn open(
    cx: &mut gpui::TestAppContext,
    backend: Arc<FakeMessageBackend>,
) -> (Entity<Root>, Entity<MessagesView>, &mut gpui::VisualTestContext) {
    open_services(cx, AppServices::default().with_message_backend(backend))
}
fn open_services(
    cx: &mut gpui::TestAppContext,
    services: AppServices,
) -> (Entity<Root>, Entity<MessagesView>, &mut gpui::VisualTestContext) {
    cx.update(|cx| {
        gpui_component::init(cx);
        crate::components::detail_host::init(cx);
        crate::components::table_columns::init(cx);
    });
    let capture = Rc::new(RefCell::new(None));
    let captured = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let messages = cx.new(|cx| MessagesView::new(window, services, 7, cx));
        captured.replace(Some(messages.clone()));
        let harness = cx.new(|_| Harness { messages });
        Root::new(harness, window, cx)
    });
    let messages = capture.borrow_mut().take().unwrap();
    cx.simulate_resize(size(px(1440.), px(900.)));
    (root, messages, cx)
}
fn set_topic(messages: &Entity<MessagesView>, topic: &str, cx: &mut gpui::VisualTestContext) {
    cx.update(|window, app| {
        messages.update(app, |view, cx| {
            view.topic
                .update(cx, |input, cx| input.set_value(topic.to_owned(), window, cx))
        })
    });
    cx.run_until_parked();
}

#[gpui::test]
fn message_table_language_change_preserves_resized_moved_columns_and_the_open_action(cx: &mut gpui::TestAppContext) {
    use crate::i18n::Language;
    use gpui_component::table::TableEvent;

    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    draw(&root, cx);

    let action_before = cx.debug_bounds("message-open-row-0").unwrap();
    let table = cx.read(|app| messages.read(app).table.clone());
    // The wide table shares its rest among the columns.
    let wide = cx.read(|app| {
        let delegate = table.read(app).delegate();
        [0, 1, 2].map(|ix| delegate.column(ix, app).width)
    });
    assert!(wide[0] > px(310.) && wide[1] > px(180.) && wide[2] > px(135.));
    cx.update(|_, app| {
        table.update(app, |table, cx| {
            table.set_selected_row(0, cx);
            let delegate = table.delegate();
            let mut widths: Vec<_> = (0..delegate.columns_count(cx))
                .map(|ix| delegate.column(ix, cx).width)
                .collect();
            widths[0] = px(238.);
            cx.emit(TableEvent::ColumnWidthsChanged(widths));
        });
    });
    cx.run_until_parked();
    cx.update(|window, app| {
        table.update(app, |table, cx| table.delegate_mut().move_column(1, 0, window, cx));
        app.set_global(Language::SimplifiedChinese);
    });
    draw(&root, cx);
    cx.read(|app| {
        let table = table.read(app);
        let delegate = table.delegate();
        assert_eq!(table.selected_row(), Some(0));
        let columns: Vec<_> = (0..3)
            .map(|ix| {
                let col = delegate.column(ix, app);
                (col.key.as_ref(), col.name.as_ref(), col.width)
            })
            .collect();
        assert_eq!(
            columns,
            [
                ("stored", "存储时间（UTC）", wide[1]),
                ("id", "消息 ID", px(238.)),
                ("queue", "队列 / 偏移量", wide[2])
            ]
        );
        assert_eq!(delegate.cell_value(0, 0), Some(format_time(row().store_timestamp)));
        assert_eq!(delegate.cell_value(0, 1), Some(row().identity.message_id));
        assert_eq!(delegate.cell_value(0, 5), None);
    });
    let action_after = cx.debug_bounds("message-open-row-0").unwrap();
    assert_eq!(action_after.left() - action_before.left(), px(238.) - wide[0]);
    let theme_before = cx.read(|app| app.palette().canvas);
    cx.update(|_, app| crate::theme::apply(gpui_component::ThemeMode::Dark, app));
    draw(&root, cx);
    assert_ne!(cx.read(|app| app.palette().canvas), theme_before);
    assert_eq!(cx.debug_bounds("message-open-row-0").unwrap(), action_after);
    cx.read(|app| assert_eq!(table.read(app).selected_row(), Some(0)));
    cx.update(|window, app| table.focus_handle(app).focus(window));
    cx.simulate_keystrokes("enter");
    assert!(cx.read(|app| messages.read(app).detail.is_some()));
    assert_eq!(backend.calls().query.len(), 1);
}

#[gpui::test]
fn selection_follows_the_message_and_enter_opens_nothing_after_it_disappears(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    let message = |id: &str| {
        let mut message = row();
        message.identity.message_id = id.into();
        message
    };
    let reply = |ids: &[&str], extent| MessageSearchPage {
        rows: ids.iter().map(|id| message(id)).collect(),
        extent,
    };
    backend.queue_query(Ok(reply(&["a", "b"], MessagePageExtent::MoreMayExist)));
    draw(&root, cx);
    click(cx, "message-search");
    let table = cx.read(|app| messages.read(app).table.clone());
    cx.update(|window, app| {
        table.update(app, |table, cx| table.set_selected_row(1, cx));
        table.focus_handle(app).focus(window);
    });
    backend.queue_query(Ok(reply(&["b", "c"], MessagePageExtent::MoreMayExist)));
    draw(&root, cx);
    click(cx, "message-refresh");
    cx.read(|app| {
        let table = table.read(app);
        assert_eq!(table.selected_row(), Some(0));
        assert_eq!(table.delegate().rows[0].identity.message_id, "b");
    });

    backend.queue_query(Ok(reply(&[], MessagePageExtent::End)));
    draw(&root, cx);
    click(cx, "message-next-page");
    draw(&root, cx);
    cx.read(|app| assert_eq!(table.read(app).selected_row(), None));
    cx.update(|window, app| table.focus_handle(app).focus(window));
    cx.simulate_keystrokes("enter");
    assert!(cx.read(|app| messages.read(app).detail.is_none()));
    // The empty page is the end of the scan. Previous still returns to the last page with rows.
    click(cx, "message-next-page");
    assert_eq!(backend.calls().query.len(), 3);
    backend.queue_query(Ok(reply(&["b", "c"], MessagePageExtent::MoreMayExist)));
    click(cx, "message-previous-page");
    assert_eq!(backend.calls().query.len(), 4);
}

#[gpui::test]
fn message_query_fields_remain_usable_after_narrowing_in_each_mode(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend);
    draw(&root, cx);
    for (mode, field) in [
        ("message-mode-id", "message-id-field"),
        ("message-mode-key", "message-key-field"),
        ("message-mode-range", "message-begin-field"),
    ] {
        click(cx, mode);
        for (width, height) in [(1440., 900.), (930., 620.), (960., 640.)] {
            let viewport = size(px(width), px(height));
            cx.simulate_resize(viewport);
            for _ in 0..2 {
                cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
            }
            let workspace = cx.debug_bounds("messages-workspace").unwrap();
            let search = cx.debug_bounds("message-search").unwrap();
            assert!(search.bottom() <= px(height), "Search is outside the narrow window");
            let range = ["message-begin-field", "message-end-field", "message-page-size-field"];
            let fields = if mode == "message-mode-range" {
                &range[..]
            } else {
                &[field]
            };
            for selector in fields {
                let bounds = cx.debug_bounds(selector).unwrap();
                let width = if *selector == "message-page-size-field" {
                    96.
                } else {
                    176.
                };
                assert!(
                    bounds.size.width >= px(width) && bounds.size.height >= px(40.),
                    "collapsed {selector}: {bounds:?}"
                );
                assert!(bounds.left() >= workspace.left() && bounds.right() <= workspace.right());
                assert!(
                    !bounds.intersects(&search),
                    "{selector} overlaps Search: {bounds:?}, {search:?}"
                );
            }
            if mode != "message-mode-range" {
                let input = cx.debug_bounds(field).unwrap();
                assert!(input.size.width >= px(260.));
                // The label is above the input.
                cx.simulate_click(point(input.center().x, input.bottom() - px(12.)), Modifiers::default());
                cx.simulate_input("readable-query");
                cx.run_until_parked();
                cx.read(|app| {
                    let view = messages.read(app);
                    let state = if mode == "message-mode-id" {
                        &view.message_id
                    } else {
                        &view.key
                    };
                    assert!(state.read(app).value().contains("readable-query"));
                });
            }
        }
    }
}

#[gpui::test]
fn message_query_controls_apply_three_modes_page_and_refresh_the_frozen_query(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    draw(&root, cx);
    click(cx, "message-search");
    assert!(backend.calls().query.is_empty());
    set_topic(&messages, "orders", cx);
    cx.update(|window, app| {
        messages.update(app, |view, cx| {
            view.begin
                .update(cx, |input, cx| input.set_value("2026-10-30 00:00:00", window, cx));
            view.end
                .update(cx, |input, cx| input.set_value("2026-10-30 01:00:00", window, cx));
            view.page_size.update(cx, |input, cx| input.set_value("1", window, cx));
        })
    });
    cx.run_until_parked();
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    let first = backend.calls().query[0].1.clone();
    assert_eq!(
        first,
        MessageSearchQuery::TopicRange {
            topic: "orders".into(),
            begin: 1793318400000,
            end: 1793322000000,
            page: 1,
            page_size: 1
        }
    );
    backend.queue_query(Ok(MessageSearchPage {
        rows: Vec::new(),
        extent: MessagePageExtent::End,
    }));
    draw(&root, cx);
    click(cx, "message-next-page");
    assert_eq!(backend.calls().query[1].1, first.with_page(2).unwrap());
    cx.update(|_, app| assert!(messages.read(app).store.rows.value().unwrap().rows.is_empty()));
    set_topic(&messages, "other-orders", cx);
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-refresh");
    assert_eq!(backend.calls().query[2].1, first.with_page(2).unwrap());
    draw(&root, cx);
    click(cx, "message-mode-key");
    cx.update(|window, app| {
        messages.update(app, |view, cx| {
            view.key.update(cx, |input, cx| input.set_value("key-a", window, cx))
        })
    });
    cx.run_until_parked();
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    assert_eq!(
        backend.calls().query[3].1,
        MessageSearchQuery::Key {
            topic: "other-orders".into(),
            key: "key-a".into()
        }
    );
    draw(&root, cx);
    click(cx, "message-mode-id");
    cx.update(|window, app| {
        messages.update(app, |view, cx| {
            view.message_id
                .update(cx, |input, cx| input.set_value("producer-id", window, cx))
        })
    });
    cx.run_until_parked();
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    assert_eq!(
        backend.calls().query[4].1,
        MessageSearchQuery::MessageId {
            topic: "other-orders".into(),
            message_id: "producer-id".into()
        }
    );
}

#[gpui::test]
fn message_detail_cache_and_real_consume_confirmation_cancel_and_double_click(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    draw(&root, cx);
    click(cx, "message-open-row-0");
    assert!(backend.calls().payload.is_empty());
    draw(&root, cx);
    click(cx, "message-copy-id");
    cx.read(|app| {
        assert_eq!(
            app.read_from_clipboard().unwrap().text().unwrap(),
            row().identity.message_id
        )
    });
    draw(&root, cx);
    click(cx, "message-tab-trace");
    assert!(backend.calls().payload.is_empty());
    assert_eq!(backend.calls().query.len(), 1);
    let detail = cx.read(|app| messages.read(app).detail.clone().unwrap());
    backend.queue_payload(Ok(MessagePayload::bounded(
        row().identity,
        br#"{"answer":42}"#.to_vec(),
        BTreeMap::from([("tag".into(), "value".into())]),
    )));
    draw(&root, cx);
    click(cx, "message-tab-body");
    draw(&root, cx);
    assert_eq!(backend.calls().payload.len(), 1);
    assert!(cx.read(|app| detail.read(app).has_payload()));
    click(cx, "message-body-format");
    draw(&root, cx);
    click(cx, "message-tab-properties");
    assert_eq!(backend.calls().payload.len(), 1);
    draw(&root, cx);
    click(cx, "message-tab-overview");
    draw(&root, cx);
    click(cx, "message-consume");
    draw(&root, cx);
    // A missing group is an error of the form. Nothing is sent and the form stays open.
    click(cx, "message-consume-confirm");
    draw(&root, cx);
    assert!(cx.debug_bounds("message-consume-result").is_some());
    click(cx, "message-consume-close");
    assert!(backend.calls().consume.is_empty());
    draw(&root, cx);
    click(cx, "message-consume");
    draw(&root, cx);
    let form = cx.read(|app| messages.read(app).consume_form.clone().unwrap());
    cx.update(|window, app| {
        form.update(app, |form, cx| {
            form.group
                .update(cx, |input, cx| input.set_value("group-a", window, cx));
            form.client
                .update(cx, |input, cx| input.set_value("client-a", window, cx));
        })
    });
    cx.run_until_parked();
    backend.queue_consume(Ok(MessageConsumeReceipt {
        code: MessageConsumeCode::Later,
        reported_success: false,
        remark_returned: true,
    }));
    let (mut started, release, _finished) = backend.hold_next_consume();
    draw(&root, cx);
    click(cx, "message-consume-confirm");
    assert!(started.try_recv().is_ok());
    draw(&root, cx);
    assert!(cx.debug_bounds("message-consume-unavailable-reason").is_some());
    click(cx, "message-consume-confirm");
    assert_eq!(backend.calls().consume.len(), 1);
    cx.simulate_keystrokes("escape");
    cx.run_until_parked();
    draw(&root, cx);
    cx.simulate_keystrokes("escape");
    cx.run_until_parked();
    assert!(!cx.read(|app| detail.read(app).has_payload()));
    assert!(cx.read(|app| messages.read(app).mutation_task.is_some()));
    release.send(()).unwrap();
    cx.run_until_parked();
    let calls = backend.calls();
    assert_eq!(calls.consume.len(), 1);
    let command = &calls.consume[0].1;
    assert_eq!(command.identity, row().identity);
    assert_eq!(command.consumer_group, "group-a");
    assert_eq!(command.client_id.as_deref(), Some("client-a"));
    assert_eq!(command.scope, ConnectionScope::NameServer);
    cx.update(|_, app| {
        let view = messages.read(app);
        let (identity, outcome) = view.consumed.as_ref().unwrap();
        assert_eq!(identity, &row().identity);
        assert_eq!(outcome.state, ConsumeState::NotConfirmed);
        assert!(view.unknown_attempts.is_empty());
        assert!(view.mutation_task.is_none());
    });
}

#[gpui::test]
fn message_context_change_cancels_pending_read_and_drops_sensitive_detail(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    backend.queue_query(Ok(page()));
    let (mut started, _release, mut finished) = backend.hold_next_query();
    draw(&root, cx);
    click(cx, "message-search");
    assert!(started.try_recv().is_ok());
    cx.update(|window, app| messages.update(app, |view, cx| view.set_revision(8, window, cx)));
    cx.run_until_parked();
    assert!(finished.try_recv().is_ok());
    cx.update(|_, app| {
        let view = messages.read(app);
        assert!(view.store.applied.is_none());
        assert!(view.store.selected.is_none());
        assert!(view.search_is_idle());
        assert!(view.topic.read(app).value().is_empty());
    });
}

#[gpui::test]
fn message_topic_candidates_use_real_inventory_selection_and_validated_manual_fallback(cx: &mut gpui::TestAppContext) {
    use crate::services::topics::test_support::FakeTopicBackend;
    use rocketmq_dashboard_common::{
        TopicCategory, TopicCompleteness, TopicIdentity, TopicInventory, TopicInventoryItem, TopicMessageType,
    };
    let backend = Arc::new(FakeMessageBackend::default());
    let topics = Arc::new(FakeTopicBackend::default());
    let services = AppServices::default()
        .with_message_backend(backend.clone())
        .with_topic_backend(topics.clone());
    let (root, messages, cx) = open_services(cx, services);
    topics.queue_inventory(Ok(TopicInventory {
        items: vec![TopicInventoryItem {
            identity: TopicIdentity::parse("discovered-orders").unwrap(),
            category: TopicCategory::Application,
            message_type: TopicMessageType::Normal,
            clusters: Vec::new(),
            brokers: Vec::new(),
            read_queue_count: None,
            write_queue_count: None,
            permission: None,
            ordered: None,
        }],
        targets: Vec::new(),
        completeness: TopicCompleteness::Complete,
        failures: Vec::new(),
    }));
    draw(&root, cx);
    click(cx, "message-topics-refresh");
    assert_eq!(topics.calls().inventory[0].revision, 7);
    assert!(backend.calls().query.is_empty());
    draw(&root, cx);
    click(cx, "message-topic-picker");
    cx.simulate_keystrokes("down enter");
    cx.run_until_parked();
    assert_eq!(
        cx.read(|app| messages.read(app).topic.read(app).value().to_string()),
        "discovered-orders"
    );
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    assert_eq!(backend.calls().query[0].1.topic(), "discovered-orders");
    topics.queue_inventory(Err(UiError::new(
        "Topic discovery failed.",
        UiErrorCode::Connection,
        true,
    )));
    draw(&root, cx);
    click(cx, "message-topics-refresh");
    set_topic(&messages, "manual-orders", cx);
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    assert_eq!(backend.calls().query[1].1.topic(), "manual-orders");
    cx.update(|window, app| messages.update(app, |view, cx| view.set_revision(8, window, cx)));
    cx.run_until_parked();
    cx.read(|app| {
        let view = messages.read(app);
        assert!(matches!(view.topic_candidates.state, Loadable::Idle));
        assert!(view.topic_picker.read(app).selected_value().is_none());
    });
}

#[gpui::test]
fn message_results_name_their_limits_and_every_kind_of_empty_result(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    draw(&root, cx);
    click(cx, "message-mode-key");
    draw(&root, cx);
    let field = cx.debug_bounds("message-key-field").unwrap();
    cx.simulate_click(point(field.center().x, field.bottom() - px(12.)), Modifiers::default());
    cx.simulate_input("order-1");
    let rows = (0..64)
        .map(|index| {
            let mut message = row();
            message.identity.message_id = format!("id-{index}");
            message
        })
        .collect::<Vec<_>>();
    backend.queue_query(Ok(MessageSearchPage {
        rows,
        extent: MessagePageExtent::KeyLimitReached,
    }));
    cx.simulate_keystrokes("enter");
    cx.run_until_parked();
    assert_eq!(
        backend.calls().query[0].1,
        MessageSearchQuery::Key {
            topic: "orders".into(),
            key: "order-1".into()
        },
        "Enter searches and adds no line break"
    );
    draw(&root, cx);
    assert!(cx.debug_bounds("message-key-limit").is_some());
    cx.read(|app| assert_eq!(messages.read(app).table.read(app).delegate().rows.len(), 64));
    assert!(
        cx.debug_bounds("message-next-page").is_none(),
        "a Key search has no pages"
    );

    // The same tab again keeps the result. A changed range only prepares the next search.
    click(cx, "message-mode-key");
    assert!(cx.read(|app| messages.read(app).store.rows.value().is_some()));
    click(cx, "message-mode-range");
    draw(&root, cx);
    assert!(cx.debug_bounds("message-draft-changed").is_some());
    let before = cx.read(|app| messages.read(app).begin.read(app).value().to_string());
    click(cx, "message-range-1440");
    let after = cx.read(|app| messages.read(app).begin.read(app).value().to_string());
    assert!(parse_time(&after).unwrap() < parse_time(&before).unwrap());
    assert_eq!(backend.calls().query.len(), 1, "a time range starts no search");

    for extent in [MessagePageExtent::MoreMayExist, MessagePageExtent::End] {
        let rows = if extent == MessagePageExtent::End {
            Vec::new()
        } else {
            vec![row()]
        };
        backend.queue_query(Ok(MessageSearchPage { rows, extent }));
        draw(&root, cx);
        click(
            cx,
            if extent == MessagePageExtent::End {
                "message-next-page"
            } else {
                "message-search"
            },
        );
    }
    draw(&root, cx);
    assert!(cx.debug_bounds("message-result-empty").is_some());
    assert!(cx.debug_bounds("message-previous-page").is_some());
    let failure = || UiError::new("Read failed.", UiErrorCode::Connection, true);
    backend.queue_query(Err(failure()));
    draw(&root, cx);
    click(cx, "message-search");
    draw(&root, cx);
    assert!(cx.debug_bounds("message-query-failed").is_some());
}

#[gpui::test]
fn message_detail_names_truncated_content_copies_the_shown_text_and_retries_a_failed_read(
    cx: &mut gpui::TestAppContext,
) {
    use rocketmq_dashboard_common::MESSAGE_BODY_MAX_BYTES;
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    backend.queue_query(Ok(page()));
    draw(&root, cx);
    click(cx, "message-search");
    draw(&root, cx);
    click(cx, "message-open-row-0");
    backend.queue_payload(Err(UiError::new("Read failed.", UiErrorCode::Connection, true)));
    draw(&root, cx);
    click(cx, "message-tab-body");
    draw(&root, cx);
    assert!(cx.debug_bounds("message-payload-error").is_some());
    // One line of the largest size, and more properties than the preview holds.
    backend.queue_payload(Ok(MessagePayload::bounded(
        row().identity,
        vec![b'x'; MESSAGE_BODY_MAX_BYTES + 1],
        (0..200)
            .map(|index| (format!("key-{index:03}"), "value".to_owned()))
            .collect(),
    )));
    let detail = cx.read(|app| messages.read(app).detail.clone().unwrap());
    cx.update(|_, app| detail.update(app, |detail, cx| detail.load_payload(cx)));
    draw(&root, cx);
    assert!(cx.debug_bounds("message-body-truncated").is_some());
    let preview = cx.debug_bounds("message-body-preview").unwrap();
    assert!(
        preview.bottom() <= px(900.),
        "the text scrolls inside the detail: {preview:?}"
    );
    click(cx, "message-body-copy");
    let copied = cx.read(|app| app.read_from_clipboard().unwrap().text().unwrap());
    assert_eq!(copied.len(), MESSAGE_BODY_MAX_BYTES);
    click(cx, "message-tab-properties");
    draw(&root, cx);
    assert!(cx.debug_bounds("message-properties-truncated").is_some());
    assert!(cx.debug_bounds("message-properties-row-127").is_some());
    assert!(cx.debug_bounds("message-properties-row-128").is_none());
    assert_eq!(backend.calls().payload.len(), 2);
    // A changed query drops the content.
    set_topic(&messages, "other", cx);
    assert!(!cx.read(|app| detail.read(app).has_payload()));
}

#[gpui::test]
fn an_unknown_consume_result_outlives_its_dialog_and_warns_before_the_next_attempt(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeMessageBackend::default());
    let (root, messages, cx) = open(cx, backend.clone());
    set_topic(&messages, "orders", cx);
    for (attempt, expected) in [(1, ConsumeState::Unknown), (2, ConsumeState::Confirmed)] {
        backend.queue_query(Ok(page()));
        draw(&root, cx);
        click(cx, "message-search");
        // An earlier result stays on the page while another query runs.
        assert_eq!(cx.read(|app| messages.read(app).consumed.is_some()), attempt == 2);
        draw(&root, cx);
        click(cx, "message-open-row-0");
        draw(&root, cx);
        click(cx, "message-consume");
        draw(&root, cx);
        let form = cx.read(|app| messages.read(app).consume_form.clone().unwrap());
        cx.read(|app| assert_eq!(form.read(app).repeats_unknown_attempt(), attempt == 2));
        cx.update(|window, app| {
            form.update(app, |form, cx| {
                form.group
                    .update(cx, |input, cx| input.set_value("group-a", window, cx))
            })
        });
        cx.run_until_parked();
        backend.queue_consume(if attempt == 1 {
            Err(UiError::new("Unconfirmed.", UiErrorCode::Connection, false))
        } else {
            Ok(MessageConsumeReceipt {
                code: MessageConsumeCode::Success,
                reported_success: true,
                remark_returned: false,
            })
        });
        draw(&root, cx);
        click(cx, "message-consume-confirm");
        draw(&root, cx);
        // Enter must not send the command again.
        cx.simulate_keystrokes("enter");
        cx.run_until_parked();
        assert_eq!(backend.calls().consume.len(), attempt);
        cx.simulate_keystrokes("escape");
        cx.run_until_parked();
        cx.read(|app| {
            let view = messages.read(app);
            assert!(view.consume_form.is_none());
            assert_eq!(view.consumed.as_ref().unwrap().1.state, expected);
        });
    }
    draw(&root, cx);
    click(cx, "message-consume-dismiss");
    assert!(cx.read(|app| messages.read(app).consumed.is_none()));
}
