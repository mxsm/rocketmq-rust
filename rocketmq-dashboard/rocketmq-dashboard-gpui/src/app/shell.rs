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

//! Main shell: navigation sidebar, drawer, top bar and page body.

use gpui::{
    Context, InteractiveElement as _, ParentElement as _, StatefulInteractiveElement as _, Styled as _, WeakEntity,
    Window, div, img, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, IconName, StyledExt as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    sidebar::{Sidebar, SidebarGroup as GpuiSidebarGroup, SidebarMenu, SidebarMenuItem},
};

use super::RocketmqDashboard;
use crate::{
    assets::APP_MARK,
    components::{
        app_shell::uses_fixed_sidebar,
        page_header,
        sidebar::{SidebarGroup, SidebarItem, is_active, navigation_groups},
        status_badge, theme_toggle,
        topbar::{ConnectionSummary, TOPBAR_HEIGHT},
    },
    i18n::{LiveTooltip as _, tr, tr_format},
    route::{AppRoute, PageCapability},
    theme::ActivePalette as _,
};

impl RocketmqDashboard {
    pub(super) fn open_navigation_drawer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.dismiss_details(window, cx);
        // Buttons intentionally avoid taking mouse focus. Set the stable trigger focus first so
        // Root can restore it after the Sheet closes.
        self.navigation_trigger_focus.focus(window);
        let current = self.history.current().clone();
        let view = cx.entity().downgrade();
        window.open_sheet(cx, move |sheet, _window, _cx| {
            sheet
                .title(tr("Navigation"))
                .size(px(320.))
                .child(drawer_sidebar(current.clone(), view.clone()))
        });
    }

    pub(super) fn select_from_drawer(&mut self, route: AppRoute, window: &mut Window, cx: &mut Context<Self>) {
        // The drawer has no owning page, so navigation does not close it.
        window.close_sheet(cx);
        self.navigate(route, window, cx);
    }

    pub(super) fn render_app_shell(&self, window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let fixed_sidebar = uses_fixed_sidebar(window.viewport_size().width);
        let mut shell = div().size_full().flex().bg(cx.palette().canvas);
        if fixed_sidebar {
            shell = shell.child(self.render_sidebar(cx));
        }

        shell.child(
            div()
                .flex_1()
                .min_w_0()
                .h_full()
                .flex()
                .flex_col()
                .child(self.render_topbar(!fixed_sidebar, window.viewport_size().width >= px(1440.), window, cx))
                .child(self.render_page_content(cx)),
        )
    }

    fn render_sidebar(&self, cx: &mut Context<Self>) -> Sidebar<GpuiSidebarGroup<SidebarMenu>> {
        let current = self.history.current();
        let groups = navigation_groups()
            .into_iter()
            .map(|group| self.render_sidebar_group(group, current, cx))
            .collect::<Vec<_>>();

        Sidebar::left()
            .collapsible(false)
            .header(
                div()
                    .px_2()
                    .py_2()
                    .flex()
                    .items_center()
                    .gap(px(12.))
                    .child(img(APP_MARK).size(px(36.)).flex_shrink_0())
                    .child(
                        div()
                            .min_w_0()
                            .child(
                                div()
                                    .text_size(px(18.))
                                    .line_height(px(22.))
                                    .font_semibold()
                                    .text_color(cx.palette().heading)
                                    .child("RocketMQ"),
                            )
                            .child(
                                div()
                                    .text_size(px(10.))
                                    .line_height(px(14.))
                                    .font_medium()
                                    .text_color(cx.palette().auxiliary_text)
                                    .child("DASHBOARD"),
                            ),
                    ),
            )
            .children(groups)
            .footer(
                div()
                    .px_3()
                    .py_2()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(tr("Language"))
                    .child(self.language_picker.render()),
            )
    }

    fn render_sidebar_group(
        &self,
        group: SidebarGroup,
        current: &AppRoute,
        cx: &mut Context<Self>,
    ) -> GpuiSidebarGroup<SidebarMenu> {
        let menu = group.items.into_iter().fold(SidebarMenu::new(), |menu, item| {
            menu.child(self.render_sidebar_item(item, current, cx))
        });
        GpuiSidebarGroup::new(tr(group.label)).child(menu)
    }

    fn render_sidebar_item(&self, item: SidebarItem, current: &AppRoute, cx: &mut Context<Self>) -> SidebarMenuItem {
        let route = item.route.clone();
        SidebarMenuItem::new(tr(item.label))
            .active(is_active(&item, current))
            .icon(item.icon)
            .on_click(cx.listener(move |this, _, window, cx| {
                this.navigate(route.clone(), window, cx);
            }))
    }

    pub(super) fn render_fullscreen_button(&self, window: &Window, cx: &Context<Self>) -> Button {
        let (label, icon) = if window.is_fullscreen() {
            ("Exit fullscreen", IconName::Minimize)
        } else {
            ("Enter fullscreen", IconName::Maximize)
        };
        Button::new("toggle-fullscreen")
            .debug_selector(|| "toggle-fullscreen".to_owned())
            .icon(icon)
            .label(tr(label))
            .live_tooltip(move |_| tr(label))
            .ghost()
            .on_click(cx.listener(|_, _, window, cx| {
                window.toggle_fullscreen();
                cx.notify();
            }))
    }

    fn connection_summary(&self) -> ConnectionSummary {
        ConnectionSummary::from_state(&self.services.connection_state(), &self.session)
    }

    fn render_topbar(
        &self,
        show_menu: bool,
        show_full_status: bool,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let theme = cx.theme();
        let current = self.history.current();
        let connection = self.connection_summary();

        let topbar = div()
            .debug_selector(|| "topbar".to_owned())
            .h(TOPBAR_HEIGHT)
            .min_h(TOPBAR_HEIGHT)
            .max_h(TOPBAR_HEIGHT)
            .w_full()
            .flex_shrink_0()
            .px_4()
            .flex()
            .flex_nowrap()
            .items_center()
            .gap_2()
            .overflow_hidden()
            .whitespace_nowrap()
            .bg(theme.title_bar)
            .border_b_1()
            .border_color(theme.border)
            .when(show_menu, |this| {
                this.child(
                    div()
                        .id("open-navigation-trigger")
                        .track_focus(&self.navigation_trigger_focus)
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.open_navigation_drawer(window, cx);
                        }))
                        .child(
                            Button::new("open-navigation")
                                .tab_stop(false)
                                .icon(IconName::Menu)
                                .ghost()
                                .live_tooltip(|_| tr("Open navigation")),
                        ),
                )
            })
            .child(
                div()
                    .debug_selector(|| "topbar-title".to_owned())
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .font_semibold()
                    .text_color(theme.foreground)
                    .child(tr(current.title())),
            );

        let mut status = div()
            .flex()
            .items_center()
            .gap_2()
            .min_w_0()
            .flex_shrink()
            .overflow_hidden();
        if show_full_status {
            let revision_label = tr_format!("Rev %{revision}", revision = connection.revision);
            status = status
                .child(
                    status_badge::render(&connection.nameserver, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-nameserver".to_owned()),
                )
                .child(
                    status_badge::render(&connection.scope, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-scope".to_owned()),
                )
                .child(
                    status_badge::render(connection.tls, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-tls".to_owned()),
                )
                .child(
                    status_badge::render(&revision_label, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-revision".to_owned()),
                )
                .child(
                    status_badge::render(connection.admin_session_label(), theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-admin".to_owned()),
                )
                .child(
                    status_badge::render(&connection.session, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-session".to_owned()),
                )
                .child(
                    status_badge::render(tr(connection.health), theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-health".to_owned()),
                );
        } else {
            let dashboard = cx.entity().downgrade();
            status = status.child(
                status_badge::render(&connection.compact_label(), theme.muted, theme.muted_foreground)
                    .min_w_0()
                    .flex_shrink()
                    .truncate()
                    .id("compact-connection-status")
                    .live_tooltip(move |cx| {
                        div().children(
                            dashboard
                                .upgrade()
                                .map(|view| view.read(cx).connection_summary().compact_label()),
                        )
                    })
                    .debug_selector(|| "topbar-compact-status".to_owned()),
            );
        }

        topbar
            .child(status)
            .child(
                Button::new("go-back")
                    .debug_selector(|| "go-back".to_owned())
                    .icon(IconName::ArrowLeft)
                    .ghost()
                    .live_tooltip(|_| tr("Back"))
                    .on_click(cx.listener(|this, _, window, cx| this.back(window, cx))),
            )
            .child(
                Button::new("go-forward")
                    .debug_selector(|| "go-forward".to_owned())
                    .icon(IconName::ArrowRight)
                    .ghost()
                    .live_tooltip(|_| tr("Forward"))
                    .on_click(cx.listener(|this, _, window, cx| this.forward(window, cx))),
            )
            .child(
                Button::new("refresh-settings")
                    .icon(IconName::Redo)
                    .ghost()
                    .live_tooltip(|_| tr("Refresh configuration"))
                    .on_click(cx.listener(|this, _, window, cx| this.start_bootstrap(window, cx))),
            )
            .child(
                Button::new("open-ops-settings")
                    .icon(IconName::Settings)
                    .ghost()
                    .live_tooltip(|_| tr("Operations settings"))
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.navigate(AppRoute::OpsSettings, window, cx);
                    })),
            )
            .when(self.can_sign_out(), |this| {
                this.child(
                    Button::new("sign-out")
                        .icon(IconName::CircleUser)
                        .ghost()
                        .live_tooltip(|_| tr("Sign out"))
                        .on_click(cx.listener(|this, _, window, cx| this.request_sign_out(window, cx))),
                )
            })
            .when(show_menu, |bar| bar.child(self.language_picker.render()))
            .child(theme_toggle::render(cx))
            .child(self.render_fullscreen_button(window, cx))
    }

    fn render_page_content(&self, cx: &mut Context<Self>) -> gpui::Div {
        let route = self.history.current().clone();
        let (description, body) = match self.current_page_capability() {
            PageCapability::Dashboard => (
                "Inspect cluster metrics and collected history for the active connection.",
                div().size_full().child(self.legacy_pages.dashboard.clone()),
            ),
            PageCapability::Brokers => (
                "Filter real Broker inventory and inspect runtime or generation-aware configuration.",
                div().size_full().child(self.legacy_pages.brokers.clone()),
            ),
            PageCapability::Topology => (
                "Read independently observed topology layers and replication evidence in the selected environment.",
                div().size_full().child(self.legacy_pages.topology.clone()),
            ),
            PageCapability::Topics => (
                "Filter real Topic inventory and inspect independently loaded lifecycle resources.",
                div().size_full().child(self.legacy_pages.topics.clone()),
            ),
            PageCapability::Consumers => (
                "Filter real Consumer observations and inspect independently loaded group resources.",
                div().size_full().child(self.legacy_pages.consumers.clone()),
            ),
            PageCapability::Producers => (
                "Inspect discovered Producer groups and apply an explicit Topic + Group client query.",
                div().size_full().child(self.legacy_pages.producers.clone()),
            ),
            PageCapability::Messages => (
                "Search real messages, inspect bounded details, and confirm a direct-consume attempt.",
                div().size_full().child(self.legacy_pages.messages.clone()),
            ),
            PageCapability::MessageTrace => (
                "Read real client-reported Trace records for a selected message.",
                div().size_full().child(self.legacy_pages.message_trace.clone()),
            ),
            PageCapability::Monitors => (
                "Configure persisted consumer-group thresholds. Evaluation and notifications are not implemented.",
                div().size_full().child(self.legacy_pages.monitors.clone()),
            ),
            PageCapability::Acl => (
                "Confirm a Broker scope before reading or managing ACL users and structured policy entries.",
                div().size_full().child(self.legacy_pages.acl.clone()),
            ),
            PageCapability::DlqMessages => (
                "Inspect dead-letter pages, review recovery outcomes, and export one applied page.",
                div().size_full().child(self.legacy_pages.dlq.clone()),
            ),
            PageCapability::Audit => (
                "Search native operation records retained by the selected desktop storage.",
                div().size_full().child(self.legacy_pages.audit.clone()),
            ),
            PageCapability::Sessions => (
                "Manage persistent operator sessions in the selected desktop storage.",
                div().size_full().child(self.legacy_pages.sessions.clone()),
            ),
            PageCapability::OpsSettings => (
                "Manage NameServers, transport security, sessions, and local storage.",
                div().size_full().child(self.legacy_pages.ops.clone()),
            ),
            PageCapability::Proxy => (
                "Manage Proxy endpoints and the active consumer query scope.",
                div().size_full().child(self.legacy_pages.proxy.clone()),
            ),
            PageCapability::Login => ("Sign in to continue.", div()),
        };

        div()
            .debug_selector(|| "page-content".to_owned())
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_hidden()
            .flex()
            .flex_col()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex_shrink_0()
                    .px_6()
                    .pt_5()
                    .pb_3()
                    .child(page_header::render(route.title(), description, cx)),
            )
            .child(div().flex_1().min_w_0().min_h_0().overflow_hidden().child(body))
    }
}

fn drawer_sidebar(current: AppRoute, view: WeakEntity<RocketmqDashboard>) -> Sidebar<GpuiSidebarGroup<SidebarMenu>> {
    let groups = navigation_groups()
        .into_iter()
        .map(|group| drawer_sidebar_group(group, &current, view.clone()))
        .collect::<Vec<_>>();
    Sidebar::left().collapsible(false).children(groups)
}

fn drawer_sidebar_group(
    group: SidebarGroup,
    current: &AppRoute,
    view: WeakEntity<RocketmqDashboard>,
) -> GpuiSidebarGroup<SidebarMenu> {
    let menu = group.items.into_iter().fold(SidebarMenu::new(), |menu, item| {
        let route = item.route.clone();
        let active = is_active(&item, current);
        let item_view = view.clone();
        menu.child(
            SidebarMenuItem::new(tr(item.label))
                .icon(item.icon)
                .active(active)
                .on_click(move |_, window, cx| {
                    let _ = item_view.update(cx, |dashboard, cx| {
                        dashboard.select_from_drawer(route.clone(), window, cx);
                    });
                }),
        )
    });
    GpuiSidebarGroup::new(tr(group.label)).child(menu)
}
