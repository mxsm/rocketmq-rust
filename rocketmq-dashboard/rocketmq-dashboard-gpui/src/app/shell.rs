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
    AnyElement, App, ClickEvent, Context, InteractiveElement as _, IntoElement, MouseButton, ParentElement as _,
    RenderOnce, StatefulInteractiveElement as _, Styled as _, WeakEntity, Window, div, img,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Icon, IconName, Placement, Sizable as _, StyledExt as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    popover::Popover,
};

use rocketmq_dashboard_common::ConnectionScope;

use super::RocketmqDashboard;
use crate::{
    assets::{APP_MARK, DashboardIcon},
    components::{
        app_shell::{FOLDED_SIDEBAR, ShellLayout, SidebarFolded, uses_fixed_sidebar},
        page_header, quick_search,
        sidebar::navigation,
        states::{self, NoticeTone},
        status_badge, theme_toggle,
        topbar::ConnectionSummary,
    },
    i18n::{LiveTooltip as _, tr},
    route::{AppRoute, PageCapability},
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// Open parts of the shell that are not routes.
#[derive(Default)]
pub(super) struct ShellPanels {
    /// The fixed sidebar shows icons only.
    folded: bool,
    /// The active Root Sheet is the navigation drawer.
    pub(super) drawer: bool,
    pub(super) connection: bool,
    /// A dialog was open while the window size changed, so an open detail has not moved yet.
    pub(super) relocation_delayed: bool,
}

/// Drawer content. The dashboard builds its Sheet layer while it renders, so this element reads the
/// dashboard later, when it is laid out.
#[derive(IntoElement)]
struct NavigationDrawer {
    dashboard: WeakEntity<RocketmqDashboard>,
}

impl RenderOnce for NavigationDrawer {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let layout = ShellLayout::for_window(window);
        let select = self.dashboard.clone();
        div().children(self.dashboard.upgrade().map(|dashboard| {
            let dashboard = dashboard.read(cx);
            div()
                .flex()
                .flex_col()
                .gap_4()
                .child(navigation(
                    dashboard.history.current(),
                    layout,
                    false,
                    move |route, window, cx| {
                        let _ = select.update(cx, |dashboard, cx| dashboard.select_from_drawer(route, window, cx));
                    },
                    cx,
                ))
                .child(dashboard.render_language_row(layout, cx))
        }))
    }
}

impl RocketmqDashboard {
    pub(super) fn open_navigation_drawer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.dismiss_details(window, cx);
        // Buttons intentionally avoid taking mouse focus. Set the stable trigger focus first so
        // Root can restore it after the Sheet closes.
        self.navigation_trigger_focus.focus(window);
        self.panels.drawer = true;
        let view = cx.entity().downgrade();
        window.open_sheet_at(Placement::Left, cx, move |sheet, _, _| {
            let closed = view.clone();
            sheet
                .title(tr("Navigation"))
                .size(px(280.))
                .margin_top(px(0.))
                .on_close(move |_, _, cx| {
                    let _ = closed.update(cx, |dashboard, _| dashboard.panels.drawer = false);
                })
                .child(NavigationDrawer {
                    dashboard: view.clone(),
                })
        });
    }

    pub(super) fn select_from_drawer(&mut self, route: AppRoute, window: &mut Window, cx: &mut Context<Self>) {
        self.close_navigation_drawer(window, cx);
        self.navigate(route, window, cx);
    }

    /// The drawer has no owning page, so navigation and resizing close it here.
    fn close_navigation_drawer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if std::mem::take(&mut self.panels.drawer) {
            window.close_sheet(cx);
        }
    }

    /// Replaces an open drawer when the window becomes wide enough for the fixed sidebar. The page
    /// and an open detail do not change.
    pub(super) fn sync_shell_size(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if uses_fixed_sidebar(window.viewport_size().width) {
            self.close_navigation_drawer(window, cx);
        }
        self.relocate_details(window, cx);
    }

    pub(super) fn toggle_navigation(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if uses_fixed_sidebar(window.viewport_size().width) {
            self.panels.folded = !self.panels.folded;
            cx.set_global(SidebarFolded(self.panels.folded));
            cx.notify();
        } else {
            self.open_navigation_drawer(window, cx);
        }
    }

    pub(super) fn render_app_shell(&self, window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let layout = ShellLayout::for_window(window);
        div()
            .size_full()
            .flex()
            .bg(cx.palette().canvas)
            .when_some(layout.sidebar, |shell, width| {
                shell.child(self.render_sidebar(width, layout, cx))
            })
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .h_full()
                    .flex()
                    .flex_col()
                    .child(self.render_topbar(layout, window, cx))
                    .child(self.render_page_content(layout, window, cx)),
            )
    }

    fn render_sidebar(&self, width: gpui::Pixels, layout: ShellLayout, cx: &mut Context<Self>) -> gpui::Div {
        let folded = self.panels.folded;
        let palette = *cx.palette();
        let view = cx.entity().downgrade();
        let navigation = navigation(
            self.history.current(),
            layout,
            folded,
            move |route, window, cx| {
                let _ = view.update(cx, |dashboard, cx| dashboard.navigate(route, window, cx));
            },
            cx,
        );
        div()
            .debug_selector(|| "sidebar".to_owned())
            .w(if folded { FOLDED_SIDEBAR } else { width })
            .h_full()
            .flex_shrink_0()
            .flex()
            .flex_col()
            .bg(palette.rail)
            .border_r_1()
            .border_color(palette.line)
            .child(
                div()
                    .h(layout.brand)
                    .flex_shrink_0()
                    .px(px(18.))
                    .flex()
                    .items_center()
                    .gap(px(10.))
                    .when(folded, |brand| brand.px_0().justify_center())
                    .child(img(APP_MARK).size(px(if folded { 34. } else { 38. })).flex_shrink_0())
                    .when(!folded, |brand| brand.child(render_wordmark(cx))),
            )
            .child(
                div()
                    .id("sidebar-navigation")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .px(px(if folded || layout.nav_text < px(14.) { 10. } else { 13. }))
                    .pt(px(6.))
                    .pb_4()
                    .child(navigation),
            )
            .when(!folded, |sidebar| {
                sidebar.child(
                    div()
                        .flex_shrink_0()
                        .px(px(if layout.nav_text < px(14.) { 14. } else { 18. }))
                        .py(px(10.))
                        .border_t_1()
                        .border_color(palette.line)
                        .child(self.render_language_row(layout, cx)),
                )
            })
    }

    fn render_language_row(&self, layout: ShellLayout, cx: &App) -> gpui::Div {
        div()
            .flex()
            .items_center()
            .justify_between()
            .gap_2()
            .text_size(px(13.))
            .text_color(cx.palette().secondary_text)
            .child(div().flex_none().child(tr("Language")))
            .child(self.language_picker.render(
                // The narrow sidebar has less room for it.
                px(if layout.nav_text < px(14.) { 92. } else { 116. }),
            ))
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
            .live_tooltip(move |_| tr(label))
            .ghost()
            .on_click(cx.listener(|_, _, window, cx| {
                window.toggle_fullscreen();
                cx.notify();
            }))
    }

    /// Opens or closes the connection panel. Closing returns keyboard focus to the trigger.
    pub(super) fn set_connection_panel(&mut self, open: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.panels.connection == open {
            return;
        }
        self.panels.connection = open;
        if open {
            self.connection_panel_focus.focus(window);
        } else if self.connection_panel_focus.contains_focused(window, cx) {
            self.connection_trigger_focus.focus(window);
        }
        cx.notify();
    }

    fn render_topbar(&self, layout: ShellLayout, window: &Window, cx: &mut Context<Self>) -> gpui::Div {
        let palette = *cx.palette();
        let drawer = layout.sidebar.is_none();
        let compact = window.viewport_size().width < px(840.);
        let divider = || div().mx_1().h(px(18.)).w(px(1.)).flex_shrink_0().bg(palette.line);

        div()
            .debug_selector(|| "topbar".to_owned())
            .h(layout.topbar)
            .w_full()
            .flex_shrink_0()
            .pl(layout.gutter - px(7.))
            .pr(layout.gutter)
            .flex()
            .flex_nowrap()
            .items_center()
            .gap_1()
            .overflow_hidden()
            .whitespace_nowrap()
            .bg(palette.panel)
            .border_b_1()
            .border_color(palette.line)
            .child(
                div()
                    .id("open-navigation-trigger")
                    .debug_selector(|| "navigation-trigger".to_owned())
                    .track_focus(&self.navigation_trigger_focus)
                    .rounded(metrics::CONTROL_RADIUS)
                    .border_1()
                    .border_color(gpui::transparent_black())
                    .focus(|trigger| trigger.border_color(palette.focus_ring))
                    .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
                    .on_click(cx.listener(|this, _, window, cx| this.toggle_navigation(window, cx)))
                    .child(
                        Button::new("open-navigation")
                            .tab_stop(false)
                            .icon(if drawer { IconName::Menu } else { IconName::PanelLeft })
                            .ghost()
                            .when(!self.panels.drawer, |button| {
                                button.live_tooltip(move |_| {
                                    tr(if drawer {
                                        "Open navigation"
                                    } else {
                                        "Fold or unfold navigation"
                                    })
                                })
                            }),
                    ),
            )
            .when(!compact, |bar| bar.child(divider()))
            .child(
                Button::new("go-back")
                    .debug_selector(|| "go-back".to_owned())
                    .icon(IconName::ArrowLeft)
                    .ghost()
                    .disabled(self.history.back_target().is_none())
                    .live_tooltip(|_| tr("Back"))
                    .on_click(cx.listener(|this, _, window, cx| this.back(window, cx))),
            )
            .child(
                Button::new("go-forward")
                    .debug_selector(|| "go-forward".to_owned())
                    .icon(IconName::ArrowRight)
                    .ghost()
                    .disabled(self.history.forward_target().is_none())
                    .live_tooltip(|_| tr("Forward"))
                    .on_click(cx.listener(|this, _, window, cx| this.forward(window, cx))),
            )
            .child(self.render_connection_trigger(cx))
            .child(div().flex_1())
            .child(self.render_search_trigger(window, cx))
            .child(theme_toggle::render(cx))
            .child(self.render_fullscreen_button(window, cx))
            .when_some(self.session.username().filter(|_| self.can_sign_out()), |bar, name| {
                bar.child(divider())
                    .child(
                        div()
                            .debug_selector(|| "topbar-account".to_owned())
                            .min_w_0()
                            .flex()
                            .items_center()
                            .gap_2()
                            .text_size(px(13.))
                            .font_medium()
                            .text_color(palette.text)
                            .child(
                                div()
                                    .size(px(30.))
                                    .flex_shrink_0()
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .rounded_full()
                                    .bg(palette.selected)
                                    .text_color(palette.accent)
                                    .font_semibold()
                                    .children(name.chars().next().map(|first| first.to_uppercase().to_string())),
                            )
                            .when(!compact, |account| {
                                account.child(div().max_w(px(140.)).one_line().child(name.to_owned()))
                            }),
                    )
                    .child(
                        Button::new("sign-out")
                            .debug_selector(|| "sign-out".to_owned())
                            .icon(DashboardIcon::LogOut)
                            .ghost()
                            .live_tooltip(|_| tr("Sign out"))
                            .on_click(cx.listener(|this, _, window, cx| this.request_sign_out(window, cx))),
                    )
            })
    }

    /// A field-like button where the top bar has room for it, else an icon.
    fn render_search_trigger(&self, window: &Window, cx: &mut Context<Self>) -> AnyElement {
        let palette = *cx.palette();
        if window.viewport_size().width < px(1240.) {
            return Button::new("open-quick-search")
                .debug_selector(|| "open-quick-search".to_owned())
                .icon(IconName::Search)
                .ghost()
                .live_tooltip(|_| {
                    format!(
                        "{} ({})",
                        tr("Search pages and loaded resources"),
                        quick_search::shortcut()
                    )
                })
                .on_click(cx.listener(|this, _, window, cx| this.open_quick_search(window, cx)))
                .into_any_element();
        }
        div()
            .id("open-quick-search")
            .debug_selector(|| "open-quick-search".to_owned())
            .tab_index(0)
            .w(px(276.))
            .h(px(34.))
            .flex_shrink_0()
            .mr_2()
            .pl_3()
            .pr(px(6.))
            .flex()
            .items_center()
            .gap_2()
            .rounded(metrics::CONTROL_RADIUS)
            .border_1()
            .border_color(palette.line)
            .bg(palette.canvas)
            .text_size(px(13.))
            .text_color(palette.secondary_text)
            .cursor_pointer()
            .hover(|field| field.bg(palette.hover))
            .focus(|field| field.border_color(palette.focus_ring))
            .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
            .on_click(cx.listener(|this, _, window, cx| this.open_quick_search(window, cx)))
            .child(Icon::new(IconName::Search).size(px(15.)))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .one_line()
                    .child(tr("Search pages or resources")),
            )
            .child(
                div()
                    .flex_none()
                    .px(px(6.))
                    .rounded(px(5.))
                    .border_1()
                    .border_color(palette.line)
                    .bg(palette.panel)
                    .text_size(px(11.))
                    .child(quick_search::shortcut()),
            )
            .into_any_element()
    }

    /// Environment and availability stay visible. The panel holds the complete connection state.
    fn render_connection_trigger(&self, cx: &mut Context<Self>) -> gpui::Stateful<gpui::Div> {
        let palette = *cx.palette();
        let summary = ConnectionSummary::from_state(&self.services.connection_state(), &self.session);
        let (tone, status) = summary.status();
        let (_, status_color) = tone.colors(cx);
        let view = cx.entity().downgrade();
        let panel_view = view.clone();
        let panel_focus = self.connection_panel_focus.clone();
        let environment = summary.environment.clone();
        let trigger = Button::new("connection-details")
            .tab_stop(false)
            .ghost()
            .when(!self.panels.connection, |trigger| {
                trigger.live_tooltip(|_| tr("Connection details"))
            })
            .child(
                div()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2()
                    .text_size(px(13.5))
                    .child(
                        Icon::from(DashboardIcon::Layers)
                            .size(px(16.))
                            .text_color(palette.auxiliary_text),
                    )
                    .child(
                        div()
                            .debug_selector(|| "topbar-environment".to_owned())
                            .max_w(px(200.))
                            .one_line()
                            .font_medium()
                            .child(environment),
                    )
                    .when(summary.uses_proxy(), |trigger| {
                        trigger.child(
                            status_badge::render("Proxy", status_badge::BadgeTone::Neutral, cx)
                                .debug_selector(|| "topbar-scope".to_owned()),
                        )
                    })
                    .child(
                        Icon::new(IconName::ChevronDown)
                            .size(px(13.))
                            .text_color(palette.auxiliary_text),
                    )
                    .child(
                        div()
                            .debug_selector(|| "topbar-connection-status".to_owned())
                            .ml_1()
                            .flex()
                            .items_center()
                            .gap(px(7.))
                            .text_size(px(12.5))
                            .font_medium()
                            .text_color(status_color)
                            .child(div().size(px(7.)).flex_shrink_0().rounded_full().bg(status_color))
                            .child(tr(status)),
                    ),
            );

        div()
            .id("connection-trigger")
            .debug_selector(|| "connection-trigger".to_owned())
            .track_focus(&self.connection_trigger_focus)
            .flex_shrink_0()
            .rounded(metrics::CONTROL_RADIUS)
            .border_1()
            .border_color(gpui::transparent_black())
            .focus(|trigger| trigger.border_color(palette.focus_ring))
            // The popover handles the mouse. This element adds the keyboard path that it lacks.
            .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
            .on_click(cx.listener(|this, event: &ClickEvent, window, cx| {
                if event.is_keyboard() {
                    this.set_connection_panel(!this.panels.connection, window, cx);
                }
            }))
            .child(
                Popover::new("connection-panel")
                    .open(self.panels.connection)
                    .track_focus(&self.connection_panel_focus)
                    .on_open_change(move |open, window, cx| {
                        let _ = view.update(cx, |this, cx| this.set_connection_panel(*open, window, cx));
                    })
                    .trigger(trigger)
                    .content(move |_, _, cx| {
                        div()
                            .track_focus(&panel_focus)
                            .child(render_connection_panel(&summary, panel_view.clone(), cx))
                    }),
            )
    }

    /// Says why a page cannot read with the query scope of this environment, and where to change it.
    fn render_scope_notice(&self, cx: &mut Context<Self>) -> Option<gpui::Div> {
        let config = self.services.connection_state().config;
        if config.scope != ConnectionScope::Proxy {
            return None;
        }
        let capability = self.current_page_capability();
        let (tone, text) = if capability.needs_nameserver_scope() {
            (
                NoticeTone::Info,
                tr(
                    "This page reads only through the NameServer. It is not available while consumer queries use a Proxy.",
                ),
            )
        } else if capability == PageCapability::Consumers && config.current_proxy.is_none() {
            (
                NoticeTone::Warning,
                tr("No Proxy is selected. Consumer queries never fall back to the NameServer on their own."),
            )
        } else {
            return None;
        };
        Some(
            states::notice(tone, text, cx)
                .debug_selector(|| "scope-notice".to_owned())
                .child(
                    Button::new("scope-notice-open")
                        .debug_selector(|| "scope-notice-open".to_owned())
                        .label(tr("Proxy settings"))
                        .small()
                        .outline()
                        .on_click(cx.listener(|this, _, window, cx| this.navigate(AppRoute::Proxy, window, cx))),
                ),
        )
    }

    fn render_page_content(&self, layout: ShellLayout, window: &Window, cx: &mut Context<Self>) -> gpui::Div {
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
                "Find a producer group and query its client connections for one Topic.",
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

        let actions = matches!(route, AppRoute::Dashboard).then(|| {
            self.legacy_pages
                .dashboard
                .update(cx, |view, cx| view.render_header_actions(cx))
        });

        // A flex item knows its limited width while its children are laid out. A percentage width
        // with a maximum would lay them out against the full window.
        div().flex_1().min_h_0().w_full().flex().justify_center().child(
            div()
                .debug_selector(|| "page-content".to_owned())
                .flex_1()
                .min_w_0()
                .h_full()
                .overflow_hidden()
                .max_w(layout.max_page())
                .flex()
                .flex_col()
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .flex_shrink_0()
                        .px(layout.gutter)
                        .pt_5()
                        .pb_3()
                        .child(
                            // The wrapped description needs a definite width to get its height.
                            page_header::render(route.title(), description, actions, cx)
                                .w(layout.content_width(window, cx)),
                        ),
                )
                .children(self.render_scope_notice(cx).map(|notice| {
                    // The wrapped text needs a definite width to get its height.
                    div()
                        .flex_none()
                        .px(layout.gutter)
                        .pb_3()
                        .child(notice.w(layout.content_width(window, cx)))
                }))
                .child(
                    div()
                        .w_full()
                        .flex_1()
                        .min_w_0()
                        .min_h_0()
                        .overflow_hidden()
                        .child(body),
                ),
        )
    }
}

pub(super) fn render_wordmark(cx: &App) -> gpui::Div {
    let palette = cx.palette();
    div()
        .min_w_0()
        .child(
            div()
                .text_size(px(18.))
                .line_height(px(22.))
                .font_semibold()
                .text_color(palette.heading)
                .child("RocketMQ"),
        )
        .child(
            div()
                .text_size(px(10.))
                .line_height(px(14.))
                .font_medium()
                .text_color(palette.auxiliary_text)
                .child("DASHBOARD"),
        )
}

fn render_connection_panel(
    summary: &ConnectionSummary,
    dashboard: WeakEntity<RocketmqDashboard>,
    cx: &App,
) -> AnyElement {
    let palette = cx.palette();
    let reload = dashboard.clone();
    div()
        .debug_selector(|| "connection-panel".to_owned())
        .w(px(350.))
        .flex()
        .flex_col()
        .gap_3()
        .child(
            div()
                .font_semibold()
                .text_color(palette.heading)
                .child(tr("Connection details")),
        )
        .child(
            div()
                .flex()
                .flex_col()
                .gap_2()
                .text_size(px(13.))
                .children(summary.fields().map(|field| {
                    div()
                        .debug_selector(move || field.id.to_owned())
                        .flex()
                        .gap_3()
                        .child(
                            div()
                                .w(px(150.))
                                .flex_shrink_0()
                                .text_color(palette.auxiliary_text)
                                .child(tr(field.label)),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .whitespace_normal()
                                .text_color(palette.text)
                                .child(field.value),
                        )
                })),
        )
        .child(
            div()
                .pt_3()
                .border_t_1()
                .border_color(palette.line)
                .flex()
                .flex_wrap()
                .gap_2()
                .child(
                    Button::new("refresh-settings")
                        .debug_selector(|| "refresh-settings".to_owned())
                        .icon(IconName::Redo)
                        .label(tr("Reload configuration"))
                        .outline()
                        .small()
                        .on_click(move |_, window, cx| {
                            let _ = reload.update(cx, |this, cx| {
                                this.set_connection_panel(false, window, cx);
                                this.start_bootstrap(window, cx);
                            });
                        }),
                )
                .child(
                    Button::new("open-ops-settings")
                        .debug_selector(|| "open-ops-settings".to_owned())
                        .icon(IconName::Settings)
                        .label(tr("Operations Settings"))
                        .outline()
                        .small()
                        .on_click(move |_, window, cx| {
                            let _ = dashboard.update(cx, |this, cx| {
                                this.set_connection_panel(false, window, cx);
                                this.navigate(AppRoute::OpsSettings, window, cx);
                            });
                        }),
                ),
        )
        .into_any_element()
}
