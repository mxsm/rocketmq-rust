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

//! Producer clients of the applied Topic and group: the table and the detail of one client.

use gpui::{
    App, Context, InteractiveElement as _, IntoElement, ParentElement as _, Styled as _, WeakEntity, Window, div, px,
};
use gpui_component::{
    IconName, Sizable as _,
    button::ButtonVariants as _,
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{ConsumerClientIdentity, ConsumerClientObservation};

use super::ProducersView;
use crate::{
    components::focus_button::focus_button,
    components::table_columns::{self, OPEN, ResourceTable, TableColumns, text},
    i18n::tr,
    theme::ActivePalette as _,
};

pub(super) struct ClientTableDelegate {
    columns: TableColumns,
    rows: Vec<ConsumerClientObservation>,
    loading: bool,
    owner: WeakEntity<ProducersView>,
}

impl ClientTableDelegate {
    pub(super) fn new(owner: WeakEntity<ProducersView>, cx: &App) -> Self {
        Self {
            columns: TableColumns::new(
                [
                    text("client", "Client ID", 260.),
                    text("address", "Address", 190.),
                    text("language", "Language", 90.),
                    text("version", "Version", 90.),
                    text("actions", "Actions", 90.),
                ],
                cx,
            )
            .with_compact([
                text("client", "Client ID", 190.),
                text("address", "Address", 180.),
                OPEN,
            ]),
            rows: Vec::new(),
            loading: false,
            owner,
        }
    }

    pub(super) fn set_rows(&mut self, rows: Vec<ConsumerClientObservation>, loading: bool) {
        self.rows = rows;
        self.loading = loading;
    }

    pub(super) fn row(&self, row: usize) -> Option<&ConsumerClientObservation> {
        self.rows.get(row)
    }
}

pub(super) fn connection_key(client: &ConsumerClientObservation) -> (ConsumerClientIdentity, String) {
    (client.identity.clone(), client.address.clone())
}

impl ResourceTable for ClientTableDelegate {
    /// A client has one connection to each Broker, so its ID alone does not name a row.
    type Key = (ConsumerClientIdentity, String);

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(connection_key)
    }
}

impl TableDelegate for ClientTableDelegate {
    fn columns_count(&self, _: &App) -> usize {
        self.columns.len()
    }

    fn rows_count(&self, _: &App) -> usize {
        self.rows.len()
    }

    fn column(&self, index: usize, _: &App) -> &Column {
        self.columns.column(index)
    }

    fn move_column(&mut self, from: usize, to: usize, _: &mut Window, _: &mut Context<TableState<Self>>) {
        self.columns.move_column(from, to);
    }

    fn render_th(&mut self, index: usize, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        self.columns.header(index)
    }

    fn loading(&self, _: &App) -> bool {
        self.loading
    }

    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        _: &mut Window,
        _: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let client = &self.rows[row];
        let owner = self.owner.clone();
        let copied = |id: &'static str, value: String| {
            let owner = owner.clone();
            table_columns::identifier((id, row), value, move |value, window, cx| {
                let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
            })
        };
        match self.columns.key(column) {
            "client" => copied("producer-row-copy-client", client.identity.as_str().to_owned()),
            "address" => copied("producer-row-copy-address", client.address.clone()),
            "language" => self.columns.cell(column, client.language.clone()),
            "version" => self.columns.cell(column, client.version_description.clone()),
            _ => table_columns::open_button(&self.columns, ("producer-open-client", row))
                .debug_selector(move || format!("producer-open-client-{row}"))
                .on_click(move |_, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.open_client(row, window, cx));
                })
                .into_any_element(),
        }
    }
}

/// Shows every field of one client with its own copy action.
pub(super) fn render_detail(
    client: &ConsumerClientObservation,
    owner: &WeakEntity<ProducersView>,
    cx: &App,
) -> gpui::Div {
    let palette = cx.palette();
    let fields = [
        (
            "producer-copy-client",
            "Client ID",
            "Copy client ID",
            client.identity.as_str().to_owned(),
        ),
        (
            "producer-copy-address",
            "Address",
            "Copy address",
            client.address.clone(),
        ),
        (
            "producer-copy-language",
            "Language",
            "Copy language",
            client.language.clone(),
        ),
        (
            "producer-copy-version",
            "Version",
            "Copy version",
            format!("{} ({})", client.version_description, client.version),
        ),
    ];
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .children(fields.into_iter().map(|(id, label, copy, value)| {
            let owner = owner.clone();
            div()
                .w_full()
                .min_w_0()
                .py_2()
                .flex()
                .items_start()
                .gap_3()
                .text_sm()
                .border_b_1()
                .border_color(palette.line)
                .child(
                    div()
                        .w(px(96.))
                        .flex_none()
                        .text_color(palette.secondary_text)
                        .child(tr(label)),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_color(palette.text)
                        .child(value.clone()),
                )
                .child(
                    focus_button(id)
                        .debug_selector(move || id.to_owned())
                        .icon(IconName::Copy)
                        .tooltip(tr(copy))
                        .xsmall()
                        .ghost()
                        .flex_none()
                        .on_click(move |_, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.copy(value.clone(), window, cx));
                        }),
                )
        }))
        .child(
            div()
                .mt_3()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .whitespace_normal()
                .child(tr("Brokers report only these fields. They do not report the status, the throughput or the last activity of a client.")),
        )
}
