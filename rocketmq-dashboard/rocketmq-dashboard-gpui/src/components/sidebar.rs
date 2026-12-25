// Copyright 2025 The RocketMQ Rust Authors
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

//! Typed navigation data and its rendering.

use std::rc::Rc;

use gpui::{
    App, Div, InteractiveElement as _, MouseButton, ParentElement as _, StatefulInteractiveElement as _, Styled as _,
    Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{Icon, IconName, StyledExt as _};

use crate::{
    assets::DashboardIcon,
    components::app_shell::ShellLayout,
    i18n::{LiveTooltip as _, tr},
    route::AppRoute,
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// A typed navigation item, avoiding label or path comparisons in UI event handling.
#[derive(Clone)]
pub struct SidebarItem {
    /// The route emitted when the item is activated.
    pub route: AppRoute,
    /// Accessible visual label.
    pub label: &'static str,
    /// Bundled component icon or project icon.
    pub icon: Icon,
}

/// A visual group in the navigation sidebar.
#[derive(Clone)]
pub struct SidebarGroup {
    /// Group heading.
    pub label: &'static str,
    /// Items in display order.
    pub items: Vec<SidebarItem>,
}

/// Returns every navigable route in its fixed group.
pub fn navigation_groups() -> Vec<SidebarGroup> {
    fn item(route: AppRoute, label: &'static str, icon: impl Into<Icon>) -> SidebarItem {
        SidebarItem {
            route,
            label,
            icon: icon.into(),
        }
    }
    vec![
        SidebarGroup {
            label: "Cluster monitoring",
            items: vec![
                item(AppRoute::Dashboard, "Dashboard", IconName::LayoutDashboard),
                item(AppRoute::Topology, "Topology", DashboardIcon::Network),
                item(AppRoute::Brokers, "Brokers", DashboardIcon::Server),
            ],
        },
        SidebarGroup {
            label: "Resources",
            items: vec![
                item(AppRoute::Topics, "Topics", DashboardIcon::Layers),
                item(AppRoute::Consumers, "Consumers", DashboardIcon::Users),
                item(AppRoute::Producers, "Producers", DashboardIcon::RadioTower),
            ],
        },
        SidebarGroup {
            label: "Message tools",
            items: vec![
                item(AppRoute::Messages, "Messages", IconName::Search),
                item(AppRoute::MessageTrace, "Message Trace", DashboardIcon::Route),
                item(AppRoute::DlqMessages, "DLQ Messages", DashboardIcon::MailWarning),
            ],
        },
        SidebarGroup {
            label: "Operations and security",
            items: vec![
                item(AppRoute::Monitors, "Monitor rules", DashboardIcon::BellRing),
                item(AppRoute::Acl, "Access Control", DashboardIcon::ShieldCheck),
                item(AppRoute::Audit, "Audit", DashboardIcon::ScrollText),
                item(AppRoute::Sessions, "Sessions", DashboardIcon::History),
                item(AppRoute::Proxy, "Proxy", DashboardIcon::Cable),
                item(AppRoute::OpsSettings, "Operations Settings", IconName::Settings),
            ],
        },
    ]
}

/// Renders the grouped navigation shared by the fixed sidebar and the drawer.
///
/// Every entry can be reached with Tab and opened with Enter or Space. A folded sidebar keeps the
/// entry name in a tooltip.
pub(crate) fn navigation(
    current: &AppRoute,
    layout: ShellLayout,
    folded: bool,
    on_select: impl Fn(AppRoute, &mut Window, &mut App) + 'static,
    cx: &App,
) -> Div {
    let palette = cx.palette();
    let on_select = Rc::new(on_select);
    let mut list = div().flex().flex_col();
    // A narrow sidebar needs the room for the names.
    let inset = px(if layout.nav_text < px(14.) { 9. } else { 12. });
    let mut index = 0_usize;
    for (position, group) in navigation_groups().into_iter().enumerate() {
        let mut section = div()
            .flex()
            .flex_col()
            .gap(px(2.))
            .when(position > 0, |section| section.mt(layout.nav_group_gap))
            .when(folded && position > 0, |section| {
                section.pt_2().border_t_1().border_color(palette.line)
            })
            .when(!folded, |section| {
                section.child(
                    div()
                        .px(px(13.))
                        .pb(px(4.))
                        .text_size(px(11.5))
                        .line_height(px(16.))
                        .text_color(palette.auxiliary_text)
                        .child(tr(group.label)),
                )
            });
        for item in group.items {
            let active = is_active(&item, current);
            let (route, label) = (item.route, item.label);
            let on_select = on_select.clone();
            section = section.child(
                div()
                    .id(("navigation-item", index))
                    .debug_selector(move || format!("navigation-item-{label}"))
                    .tab_index(0)
                    .w_full()
                    .h(layout.nav_row)
                    .flex_shrink_0()
                    .px(inset)
                    .flex()
                    .items_center()
                    .gap(inset)
                    .when(folded, |row| row.justify_center().px_0())
                    .rounded(metrics::CONTROL_RADIUS)
                    .border_1()
                    .border_color(gpui::transparent_black())
                    .text_size(layout.nav_text)
                    .text_color(if active { palette.accent } else { palette.secondary_text })
                    .when(active, |row| row.bg(palette.selected).font_semibold())
                    .when(!active, |row| {
                        row.hover(|row| row.bg(palette.hover).text_color(palette.heading))
                    })
                    .focus(|row| row.border_color(palette.focus_ring))
                    // A click selects the entry. Only the keyboard shows the focus border.
                    .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
                    .cursor_pointer()
                    .child(
                        item.icon
                            .size(px(17.))
                            .when(!active, |icon| icon.text_color(palette.auxiliary_text)),
                    )
                    .when(!folded, |row| {
                        row.child(div().flex_1().min_w_0().one_line().child(tr(label)))
                    })
                    .when(folded, |row| row.live_tooltip(move |_| tr(label)))
                    .on_click(move |_, window, cx| on_select(route.clone(), window, cx)),
            );
            index += 1;
        }
        list = list.child(section);
    }
    list
}

/// Checks active navigation using route variants, including details that belong to a list page.
pub const fn is_active(item: &SidebarItem, current: &AppRoute) -> bool {
    matches!(
        (&item.route, current),
        (AppRoute::Dashboard, AppRoute::Dashboard)
            | (AppRoute::Topology, AppRoute::Topology)
            | (AppRoute::Brokers, AppRoute::Brokers | AppRoute::BrokerDetail { .. })
            | (AppRoute::Topics, AppRoute::Topics | AppRoute::TopicDetail { .. })
            | (
                AppRoute::Consumers,
                AppRoute::Consumers | AppRoute::ConsumerDetail { .. }
            )
            | (AppRoute::Producers, AppRoute::Producers)
            | (AppRoute::Messages, AppRoute::Messages)
            | (AppRoute::DlqMessages, AppRoute::DlqMessages)
            | (AppRoute::MessageTrace, AppRoute::MessageTrace)
            | (AppRoute::Acl, AppRoute::Acl)
            | (AppRoute::Monitors, AppRoute::Monitors)
            | (AppRoute::Audit, AppRoute::Audit)
            | (AppRoute::Sessions, AppRoute::Sessions)
            | (AppRoute::OpsSettings, AppRoute::OpsSettings)
            | (AppRoute::Proxy, AppRoute::Proxy)
    )
}

#[cfg(test)]
mod tests {
    use super::{is_active, navigation_groups};
    use crate::route::{
        AppRoute, BrokerTab, RouteKey,
        tests::{ROUTE_VARIANTS, detail_routes, variant_index},
    };

    #[test]
    fn broker_detail_selects_the_typed_broker_navigation_item() {
        let broker = navigation_groups()
            .into_iter()
            .flat_map(|group| group.items)
            .find(|item| item.route == AppRoute::Brokers)
            .expect("Broker navigation item must exist");
        let current = AppRoute::BrokerDetail {
            broker: RouteKey::parse("broker-a").expect("valid broker key"),
            tab: BrokerTab::Overview,
        };

        assert!(is_active(&broker, &current));
    }

    #[test]
    fn navigation_keeps_the_four_approved_groups_in_order() {
        let groups = navigation_groups()
            .into_iter()
            .map(|group| (group.label, group.items.len()))
            .collect::<Vec<_>>();
        assert_eq!(
            groups,
            [
                ("Cluster monitoring", 3),
                ("Resources", 3),
                ("Message tools", 3),
                ("Operations and security", 6)
            ]
        );
    }

    #[test]
    fn navigation_covers_every_route_except_sign_in_exactly_once() {
        let items = navigation_groups()
            .into_iter()
            .flat_map(|group| group.items)
            .collect::<Vec<_>>();
        assert_eq!(items.len(), 15);

        let mut covered = [false; ROUTE_VARIANTS];
        for route in items.iter().map(|item| item.route.clone()).chain(detail_routes()) {
            let owners = items.iter().filter(|item| is_active(item, &route)).count();
            assert_eq!(owners, 1, "{route} must highlight one navigation item");
            covered[variant_index(&route)] = true;
        }

        assert!(items.iter().all(|item| !is_active(item, &AppRoute::Login)));
        let uncovered = covered
            .iter()
            .enumerate()
            .filter_map(|(index, covered)| (!covered).then_some(index))
            .collect::<Vec<_>>();
        assert_eq!(uncovered, [variant_index(&AppRoute::Login)]);
    }
}
