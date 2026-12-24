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

//! Typed navigation data for the official component Sidebar.

use gpui_component::{Icon, IconName};

use crate::{assets::DashboardIcon, route::AppRoute};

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

/// Returns the three fixed groups of navigable delivery-one routes.
pub fn navigation_groups() -> Vec<SidebarGroup> {
    vec![
        SidebarGroup {
            label: "Overview",
            items: vec![
                SidebarItem {
                    route: AppRoute::Dashboard,
                    label: "Dashboard",
                    icon: IconName::LayoutDashboard.into(),
                },
                SidebarItem {
                    route: AppRoute::Brokers,
                    label: "Brokers",
                    icon: DashboardIcon::Server.into(),
                },
                SidebarItem {
                    route: AppRoute::Topology,
                    label: "Topology",
                    icon: DashboardIcon::Network.into(),
                },
            ],
        },
        SidebarGroup {
            label: "Messaging",
            items: vec![
                SidebarItem {
                    route: AppRoute::Topics,
                    label: "Topics",
                    icon: DashboardIcon::Layers.into(),
                },
                SidebarItem {
                    route: AppRoute::Consumers,
                    label: "Consumers",
                    icon: DashboardIcon::Users.into(),
                },
                SidebarItem {
                    route: AppRoute::Producers,
                    label: "Producers",
                    icon: DashboardIcon::RadioTower.into(),
                },
                SidebarItem {
                    route: AppRoute::Messages,
                    label: "Messages",
                    icon: IconName::Search.into(),
                },
            ],
        },
        SidebarGroup {
            label: "Operations",
            items: vec![
                SidebarItem {
                    route: AppRoute::DlqMessages,
                    label: "DLQ Messages",
                    icon: DashboardIcon::MailWarning.into(),
                },
                SidebarItem {
                    route: AppRoute::MessageTrace,
                    label: "Message Trace",
                    icon: DashboardIcon::Route.into(),
                },
                SidebarItem {
                    route: AppRoute::Acl,
                    label: "Access Control",
                    icon: DashboardIcon::ShieldCheck.into(),
                },
                SidebarItem {
                    route: AppRoute::Monitors,
                    label: "Monitor rules",
                    icon: DashboardIcon::BellRing.into(),
                },
                SidebarItem {
                    route: AppRoute::OpsSettings,
                    label: "Operations Settings",
                    icon: IconName::Settings.into(),
                },
                SidebarItem {
                    route: AppRoute::Audit,
                    label: "Audit",
                    icon: DashboardIcon::ScrollText.into(),
                },
                SidebarItem {
                    route: AppRoute::Sessions,
                    label: "Sessions",
                    icon: DashboardIcon::History.into(),
                },
                SidebarItem {
                    route: AppRoute::Proxy,
                    label: "Proxy",
                    icon: DashboardIcon::Cable.into(),
                },
            ],
        },
    ]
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
