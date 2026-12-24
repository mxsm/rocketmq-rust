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
//! List panels: a toolbar, a scrolling body and a pager. The three kinds of paging differ in what
//! What a command changed on each of its targets.

use gpui::{App, Div, ParentElement as _, SharedString, Styled as _, div};

use crate::{
    components::status_badge::{self, BadgeTone},
    i18n::tr,
    theme::ActivePalette as _,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepResult {
    Applied,
    NotApplied,
    /// The request may have run although no confirmation arrived.
    Unconfirmed,
}

/// Shows one target with its result. The reason explains a result other than [`StepResult::Applied`].
pub(crate) fn step(target: impl Into<SharedString>, result: StepResult, reason: Option<String>, cx: &App) -> Div {
    let palette = cx.palette();
    let (label, tone) = match result {
        StepResult::Applied => (tr("Applied"), BadgeTone::Success),
        StepResult::NotApplied => (tr("Not applied"), BadgeTone::Danger),
        StepResult::Unconfirmed => (tr("Unconfirmed"), BadgeTone::Warning),
    };
    div()
        .w_full()
        .min_w_0()
        .py_1()
        .flex()
        .items_start()
        .gap_3()
        .text_sm()
        .child(
            div()
                .flex_1()
                .min_w_0()
                .whitespace_normal()
                .text_color(palette.text)
                .child(target.into())
                .children(reason.map(|reason| {
                    div()
                        .w_full()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(reason)
                })),
        )
        .child(status_badge::dot(label, tone, cx).flex_none())
}
