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

use crate::i18n::Language;
use gpui::{App, Entity, Subscription, px};
use gpui_component::table::{Column, TableDelegate, TableEvent, TableState};

/// Keep the English title with each column as it is reordered and resized.
pub(crate) struct TableColumns(Vec<(&'static str, Column)>);

impl TableColumns {
    pub fn new(definitions: impl IntoIterator<Item = (&'static str, &'static str, f32)>, cx: &App) -> Self {
        let language = cx.try_global::<Language>().copied().unwrap_or_default();
        Self(
            definitions
                .into_iter()
                .map(|(key, english, width)| (english, Column::new(key, language.translate(english)).width(px(width))))
                .collect(),
        )
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn column(&self, index: usize) -> &Column {
        &self.0[index].1
    }

    pub fn move_column(&mut self, from: usize, to: usize) {
        let column = self.0.remove(from);
        self.0.insert(to, column);
    }

    /// GPUI caches column names for drag previews and widths for layout separately from the delegate.
    pub fn observe<D: TableDelegate>(
        table: &Entity<TableState<D>>,
        columns: fn(&mut D) -> &mut Self,
        cx: &mut App,
    ) -> [Subscription; 2] {
        table.update(cx, |_, cx| {
            let widths = cx.subscribe(&cx.entity(), move |table, _, event, _| {
                if let TableEvent::ColumnWidthsChanged(widths) = event {
                    for ((_, column), width) in columns(table.delegate_mut()).0.iter_mut().zip(widths) {
                        column.width = *width;
                    }
                }
            });
            let language = cx.observe_global::<Language>(move |table, cx| {
                let language = *cx.global::<Language>();
                for (english, column) in &mut columns(table.delegate_mut()).0 {
                    column.name = language.translate(english).into();
                }
                table.refresh(cx);
            });
            [widths, language]
        })
    }
}
