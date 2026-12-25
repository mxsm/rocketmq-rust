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

//! The exact Brokers that a command changes, grouped by cluster.

use std::collections::BTreeMap;

use gpui::{Context, Div, InteractiveElement as _, ParentElement as _, SharedString, Styled as _, div};
use gpui_component::{Disableable as _, Sizable as _, StyledExt as _, button::ButtonVariants as _, checkbox::Checkbox};

use crate::{
    components::figures,
    components::focus_button::{FocusBorder as _, focus_button},
    i18n::{tr, tr_format},
    theme::{ActivePalette as _, NumericText as _},
};

pub(crate) struct TargetOption {
    pub(crate) cluster: String,
    pub(crate) label: String,
    pub(crate) selected: bool,
}

/// Shows every target with a check box. The button of a cluster selects or clears its targets.
///
/// `set` receives the positions of the targets in `options`. The controls are named
/// `<name>-target-N` and `<name>-cluster-N`, where the clusters are in alphabetical order.
pub(crate) fn render<V: 'static>(
    name: &'static str,
    options: &[TargetOption],
    locked: bool,
    set: impl Fn(&mut V, &[usize], bool, &mut Context<V>) + Clone + 'static,
    cx: &mut Context<V>,
) -> Div {
    let palette = cx.palette();
    let mut clusters = BTreeMap::<&str, Vec<usize>>::new();
    for (index, option) in options.iter().enumerate() {
        clusters.entry(&option.cluster).or_default().push(index);
    }
    let selected = options.iter().filter(|option| option.selected).count();
    let mut list = div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .gap_2()
        .child(figures::section(
            tr("Brokers"),
            Some(div().text_sm().text_color(palette.auxiliary_text).child(tr_format!(
                "%{selected} of %{total} selected",
                selected = selected,
                total = options.len(),
            ))),
            cx,
        ));
    for (cluster_index, (cluster, members)) in clusters.into_iter().enumerate() {
        let all_selected = members.iter().all(|index| options[*index].selected);
        let rows = members
            .iter()
            .map(|&index| {
                let set = set.clone();
                Checkbox::new((SharedString::from(format!("{name}-target")), index))
                    .focus_border()
                    .debug_selector(move || format!("{name}-target-{index}"))
                    .label(options[index].label.clone())
                    .checked(options[index].selected)
                    .disabled(locked)
                    .on_click(cx.listener(move |view, checked, _, cx| {
                        set(view, &[index], *checked, cx);
                        cx.notify();
                    }))
            })
            .collect::<Vec<_>>();
        let set = set.clone();
        list = list.child(
            div()
                .w_full()
                .min_w_0()
                .p_3()
                .rounded_lg()
                .border_1()
                .border_color(palette.rule)
                .flex()
                .flex_col()
                .gap_2()
                .child(
                    div()
                        .w_full()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .one_line()
                                .text_sm()
                                .font_medium()
                                .text_color(palette.heading)
                                .child(cluster.to_owned()),
                        )
                        .child(
                            focus_button((SharedString::from(format!("{name}-cluster")), cluster_index))
                                .debug_selector(move || format!("{name}-cluster-{cluster_index}"))
                                .label(if all_selected { tr("Clear") } else { tr("Select all") })
                                .xsmall()
                                .ghost()
                                .disabled(locked)
                                .on_click(cx.listener(move |view, _, _, cx| {
                                    set(view, &members, !all_selected, cx);
                                    cx.notify();
                                })),
                        ),
                )
                .children(rows),
        );
    }
    list
}
