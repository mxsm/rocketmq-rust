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

//! Layout of the operations settings.

use gpui::{AnyElement, Div};
use gpui_component::{
    IconName, Sizable as _,
    checkbox::Checkbox,
    tab::{Tab, TabBar},
};

use super::*;
use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        endpoints::{self, EndpointRow},
        figures::{fact, section},
        list_panel::surface,
        states::NoticeTone,
        status_badge,
    },
    theme::ActivePalette as _,
};

const SECTIONS: [(OpsSection, &str, &str); 4] = [
    (OpsSection::Environments, "ops-environments", "Environments"),
    (OpsSection::Connection, "ops-connection", "Connection"),
    (OpsSection::Security, "ops-security", "Security"),
    (OpsSection::Storage, "ops-storage", "Storage"),
];

/// A titled surface with one line of explanation.
fn card(title: &'static str, about: &'static str, trailing: Option<AnyElement>, body: Div, cx: &gpui::App) -> Div {
    let header = div()
        .w_full()
        .flex()
        .flex_col()
        .gap_1()
        .px_1()
        .child(section(tr(title), trailing, cx))
        .child(
            div()
                .w_full()
                .whitespace_normal()
                .text_sm()
                .text_color(cx.palette().secondary_text)
                .child(tr(about)),
        );
    surface(Some(div().child(header)), body.w_full().min_w_0(), None, cx)
}

fn actions(buttons: impl IntoIterator<Item = Button>) -> Div {
    div().flex().flex_wrap().gap_2().children(buttons)
}

impl OpsView {
    fn render_environments(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let name = self.environment_name_input.read(cx).value();
        let create = Button::new("create-environment")
            .debug_selector(|| "create-environment".to_owned())
            .label(tr("Create environment…"))
            .primary()
            .disabled(self.busy || self.environments.is_none() || name.trim().is_empty())
            .on_click(cx.listener(|this, _, window, cx| this.request_create_environment(window, cx)));
        let mut rows = div().w_full();
        if let Some(catalog) = &self.environments {
            for (index, profile) in catalog.profiles.iter().enumerate() {
                let current = profile.id == catalog.active_id;
                let id = profile.id.clone();
                let name = profile.name.clone();
                let connection = match (&profile.current_nameserver, &profile.current_proxy) {
                    (_, Some(proxy)) if profile.scope == rocketmq_dashboard_common::ConnectionScope::Proxy => {
                        tr_format!("Proxy %{address}", address = proxy)
                    }
                    (Some(nameserver), _) => tr_format!("NameServer %{address}", address = nameserver),
                    _ => tr("No connection configured").to_owned(),
                };
                rows = rows.child(
                    div()
                        .debug_selector(move || format!("environment-row-{index}"))
                        .w_full()
                        .min_w_0()
                        .px_4()
                        .py_2()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_3()
                        .border_t_1()
                        .border_color(palette.rule)
                        .text_sm()
                        .child(
                            div()
                                .flex_1()
                                .min_w(px(220.))
                                .child(
                                    div()
                                        .flex()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            div()
                                                .min_w_0()
                                                .whitespace_normal()
                                                .font_medium()
                                                .text_color(palette.heading)
                                                .child(profile.name.clone()),
                                        )
                                        .when(current, |line| {
                                            line.child(status_badge::render(tr("Current"), BadgeTone::Accent, cx))
                                        }),
                                )
                                .child(
                                    div()
                                        .w_full()
                                        .whitespace_normal()
                                        .text_xs()
                                        .text_color(palette.auxiliary_text)
                                        .child(profile.id.as_str().to_owned()),
                                ),
                        )
                        .child(
                            div()
                                .w(px(320.))
                                .min_w_0()
                                .whitespace_normal()
                                .text_color(palette.secondary_text)
                                .child(connection),
                        )
                        .child(
                            Button::new(("switch-environment", index))
                                .debug_selector(move || format!("switch-environment-{index}"))
                                .label(tr("Switch…"))
                                .small()
                                .outline()
                                .disabled(self.busy || current)
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    this.request_switch_environment(id.clone(), name.clone(), window, cx)
                                })),
                        ),
                );
            }
        }
        let points = self.services.connection_state().unassigned_history_points;
        let rules = self
            .environments
            .as_ref()
            .map_or(0, |catalog| catalog.unassigned_monitor_rules);
        let body = div()
            .child(
                div()
                    .p_4()
                    .child(endpoints::editor(&self.environment_name_input, self.busy, vec![create])),
            )
            .child(rows)
            .when(points > 0 || rules > 0, |body| {
                body.child(div().p_3().border_t_1().border_color(palette.rule).child(states::notice(
                    NoticeTone::Info,
                    tr_format!(
                        "Legacy data awaiting environment assignment: %{points} history points and %{rules} Monitor rules. These records are excluded from the current environment.",
                        points = points,
                        rules = rules,
                    ),
                    cx,
                )))
            });
        card(
            "Environments",
            "Each environment keeps its own endpoints, TLS and VIP channel setting, and Admin credential source.",
            None,
            body,
            cx,
        )
    }

    fn render_nameservers(&self, cx: &mut Context<Self>) -> Div {
        let state = self.services.connection_state();
        let only = self.config.nameservers.len() == 1;
        let rows = self.config.nameservers.iter().enumerate().map(|(index, address)| {
            let current = self.config.current_nameserver.as_ref() == Some(address);
            let health = self
                .health
                .get(address)
                .or_else(|| state.health.as_ref().filter(|health| &health.endpoint == address));
            let availability = health.map_or(EndpointAvailability::Unknown, |health| health.availability);
            let note = match health {
                Some(health) if availability == EndpointAvailability::Unavailable => {
                    health.failure_summary.as_deref().map(|summary| tr(summary).to_owned())
                }
                Some(health) => health
                    .checked_at_epoch_ms
                    .and_then(|time| i64::try_from(time).ok())
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(|time| tr_format!("Checked %{time} UTC", time = time.format("%H:%M:%S"))),
                None => None,
            };
            let switch = {
                let address = address.clone();
                Button::new(("switch-nameserver", index))
                    .debug_selector(move || format!("switch-nameserver-{index}"))
                    .label(tr("Set current…"))
                    .small()
                    .outline()
                    .disabled(self.busy)
                    .on_click(cx.listener(move |this, _, window, cx| this.request_switch(address.clone(), window, cx)))
            };
            let remove = {
                let address = address.clone();
                Button::new(("remove-nameserver", index))
                    .debug_selector(move || format!("remove-nameserver-{index}"))
                    .label(tr("Remove…"))
                    .small()
                    .outline()
                    .danger()
                    .disabled(self.busy || (current && only))
                    .on_click(cx.listener(move |this, _, window, cx| this.request_remove(address.clone(), window, cx)))
            };
            EndpointRow {
                address: address.clone(),
                current,
                status: status_badge::dot(availability_label(availability), availability_tone(availability), cx)
                    .into_any_element(),
                note,
                actions: if current { vec![remove] } else { vec![switch, remove] },
            }
        });
        let empty = self.endpoint_input.read(cx).value().trim().is_empty();
        let editor = endpoints::editor(
            &self.endpoint_input,
            self.busy,
            vec![
                Button::new("add-nameserver")
                    .debug_selector(|| "add-nameserver".into())
                    .label(tr("Add"))
                    .primary()
                    .disabled(self.busy || empty)
                    .on_click(cx.listener(|this, _, window, cx| this.add_nameserver(window, cx))),
                Button::new("reset-nameserver-draft")
                    .debug_selector(|| "reset-nameserver-draft".into())
                    .label(tr("Reset"))
                    .ghost()
                    .disabled(self.busy || empty)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.endpoint_input
                            .update(cx, |input, cx| input.set_value("", window, cx));
                    })),
            ],
        );
        let palette = cx.palette();
        let content = if self.config.nameservers.is_empty() {
            states::empty_state(
                tr("No NameServer configured"),
                tr("Add the first one as host:port. It becomes the current one."),
                cx,
            )
        } else {
            endpoints::rows("nameserver", rows, cx)
        };
        let body = div()
            .child(div().p_4().border_b_1().border_color(palette.rule).child(editor))
            .child(content)
            .when(only, |body| {
                body.child(
                    div()
                        .px_4()
                        .pb_3()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(tr("Add another NameServer before you remove the current one.")),
                )
            });
        let check = Button::new("check-all-nameservers")
            .debug_selector(|| "check-all-nameservers".into())
            .label(tr("Check all"))
            .small()
            .outline()
            .loading(self.busy)
            .disabled(self.busy || self.config.nameservers.is_empty())
            .on_click(cx.listener(|this, _, window, cx| this.check_all(window, cx)))
            .into_any_element();
        card(
            "NameServer",
            "The pages read from the current NameServer. A check asks each endpoint once.",
            Some(check),
            body,
            cx,
        )
    }

    fn render_transport(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let draft = self.transport_draft;
        let saved = self.config.transport;
        let option = |control: Checkbox, about: &'static str, changed: bool| {
            div()
                .w_full()
                .min_w_0()
                .flex()
                .flex_col()
                .gap_1()
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(control)
                        .when(changed, |line| {
                            line.child(status_badge::render(tr("Not saved"), BadgeTone::Warning, cx))
                        }),
                )
                .child(
                    div()
                        .w_full()
                        .pl_6()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(palette.auxiliary_text)
                        .child(tr(about)),
                )
        };
        let tls = option(
            Checkbox::new("toggle-tls")
                .debug_selector(|| "toggle-tls".into())
                .text_sm()
                .label(tr("Use TLS"))
                .checked(draft.use_tls)
                .disabled(self.busy)
                .on_click(cx.listener(|this, checked: &bool, _, cx| {
                    let draft = TransportSettings {
                        use_tls: *checked,
                        ..this.transport_draft
                    };
                    this.set_transport(draft, cx);
                })),
            "Encrypts the connections to NameServers and Brokers. The cluster must accept TLS.",
            draft.use_tls != saved.use_tls,
        );
        let vip = option(
            Checkbox::new("toggle-vip")
                .debug_selector(|| "toggle-vip".into())
                .text_sm()
                .label(tr("Use the VIP channel"))
                .checked(draft.use_vip_channel)
                .disabled(self.busy)
                .on_click(cx.listener(|this, checked: &bool, _, cx| {
                    let draft = TransportSettings {
                        use_vip_channel: *checked,
                        ..this.transport_draft
                    };
                    this.set_transport(draft, cx);
                })),
            "Uses the second port of a Broker, which is its listen port minus 2.",
            draft.use_vip_channel != saved.use_vip_channel,
        );
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_4()
            .child(tls)
            .child(vip)
            .child(self.transport_actions(cx));
        card(
            "Transport",
            "The changes apply to this environment after you save them.",
            None,
            body,
            cx,
        )
    }

    fn transport_actions(&self, cx: &mut Context<Self>) -> Div {
        actions([
            Button::new("save-transport")
                .debug_selector(|| "save-transport".into())
                .label(tr("Save"))
                .primary()
                .disabled(self.busy || !self.transport_dirty)
                .on_click(cx.listener(|this, _, window, cx| this.save_transport(window, cx))),
            Button::new("discard-transport")
                .debug_selector(|| "discard-transport".into())
                .label(tr("Discard changes"))
                .ghost()
                .disabled(self.busy || !self.transport_dirty)
                .on_click(cx.listener(|this, _, _, cx| this.discard_transport(cx))),
        ])
    }

    fn render_sign_in(&self, cx: &mut Context<Self>) -> Div {
        let enabled = self.config.auth.enabled;
        let badge = if enabled {
            status_badge::render(tr("Enabled"), BadgeTone::Success, cx)
        } else {
            status_badge::render(tr("Disabled"), BadgeTone::Neutral, cx)
        };
        let session = match (enabled, self.local_authenticated) {
            (false, _) => "Not needed",
            (true, true) => "Signed in",
            (true, false) => "Signed out",
        };
        let mut buttons = Vec::new();
        if enabled && self.local_authenticated {
            buttons.push(
                Button::new("security-sign-out")
                    .debug_selector(|| "security-sign-out".into())
                    .label(tr("Sign out"))
                    .outline()
                    .disabled(self.busy)
                    .on_click(cx.listener(|this, _, _, cx| this.request_sign_out(cx))),
            );
        } else if enabled {
            buttons.push(
                Button::new("security-sign-in")
                    .debug_selector(|| "security-sign-in".into())
                    .label(tr("Sign in"))
                    .primary()
                    .disabled(self.busy)
                    .on_click(cx.listener(|this, _, _, cx| this.request_sign_in(cx))),
            );
        }
        buttons.push(
            Button::new("toggle-local-auth")
                .debug_selector(|| "toggle-local-auth".into())
                .label(if enabled {
                    tr("Disable sign-in…")
                } else {
                    tr("Enable sign-in")
                })
                .outline()
                .disabled(self.busy)
                .on_click(cx.listener(move |this, _, window, cx| {
                    if enabled {
                        this.request_disabled_sign_in(window, cx);
                    } else {
                        this.set_auth_enabled(true, window, cx);
                    }
                })),
        );
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_3()
            .child(fact(tr("Session"), tr(session).to_owned(), cx))
            .child(fact(tr("User name from"), LOGIN_USERNAME_ENV, cx))
            .child(fact(tr("Password from"), LOGIN_PASSWORD_ENV, cx))
            .child(actions(buttons));
        card(
            "Local sign-in",
            "Protects this Dashboard on this computer. It gives no access to RocketMQ.",
            Some(badge.into_any_element()),
            body,
            cx,
        )
    }

    fn render_credentials(&self, cx: &mut Context<Self>) -> Div {
        let source = self.config.auth.credential_source;
        let (next, label) = match source {
            CredentialSourceKind::Environment => (CredentialSourceKind::None, "Use no Admin credential"),
            CredentialSourceKind::None => (CredentialSourceKind::Environment, "Use environment credentials"),
        };
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_3()
            .child(fact(tr("Credential source"), credential_label(source), cx))
            .child(fact(tr("Access key from"), ADMIN_ACCESS_KEY_ENV, cx))
            .child(fact(tr("Secret key from"), ADMIN_SECRET_KEY_ENV, cx))
            .child(fact(
                tr("Security token from"),
                tr_format!("%{name} (optional)", name = ADMIN_SECURITY_TOKEN_ENV),
                cx,
            ))
            .child(actions([Button::new("toggle-admin-credential-source")
                .debug_selector(|| "toggle-admin-credential-source".into())
                .label(tr(label))
                .outline()
                .disabled(self.busy)
                .on_click(cx.listener(move |this, _, window, cx| {
                    this.set_credential_source(next, window, cx);
                }))]));
        card(
            "Admin credentials",
            "Sign the requests of this environment to RocketMQ. They do not sign you in to the Dashboard.",
            None,
            body,
            cx,
        )
    }

    /// The draft is lost only by an explicit answer, so every section says that it exists.
    fn render_draft_notice(&self, cx: &mut Context<Self>) -> Option<Div> {
        (self.transport_dirty && !self.security_only && self.section != OpsSection::Connection).then(|| {
            div()
                .debug_selector(|| "ops-transport-draft".into())
                .w_full()
                .flex_none()
                .child(
                    states::notice(
                        NoticeTone::Warning,
                        tr("The changes of TLS and the VIP channel are not saved."),
                        cx,
                    )
                    .child(
                        Button::new("ops-show-transport")
                            .debug_selector(|| "ops-show-transport".into())
                            .label(tr("Show"))
                            .small()
                            .outline()
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.set_section(OpsSection::Connection, window, cx);
                            })),
                    ),
                )
        })
    }

    fn render_error(&self, cx: &mut Context<Self>) -> Option<Div> {
        let error = self.error.as_ref()?;
        Some(
            states::notice(NoticeTone::Danger, error.localized_summary(), cx)
                .debug_selector(|| "ops-error".into())
                .when(error.is_retryable(), |notice| {
                    notice.child(
                        Button::new("ops-error-reload")
                            .debug_selector(|| "ops-error-reload".into())
                            .label(tr("Reload configuration"))
                            .small()
                            .outline()
                            .disabled(self.busy)
                            .on_click(cx.listener(|this, _, window, cx| this.reload(window, cx))),
                    )
                }),
        )
    }

    fn render_tabs(&self, cx: &mut Context<Self>) -> Div {
        let selected = SECTIONS
            .iter()
            .position(|(section, ..)| *section == self.section)
            .unwrap_or_default();
        div()
            .w_full()
            .flex_none()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_2()
            .border_b_1()
            .border_color(cx.palette().line)
            .child(
                TabBar::new("ops-sections")
                    .underline()
                    .selected_index(selected)
                    .children(
                        SECTIONS.map(|(_, name, label)| {
                            Tab::new().label(tr(label)).debug_selector(move || name.to_owned())
                        }),
                    )
                    .on_click(cx.listener(|this, index: &usize, window, cx| {
                        if let Some((section, ..)) = SECTIONS.get(*index) {
                            this.set_section(*section, window, cx);
                        }
                    })),
            )
            .child(
                Button::new("ops-reload")
                    .debug_selector(|| "ops-reload".into())
                    .icon(IconName::Redo)
                    .label(tr("Reload configuration"))
                    .tooltip(tr("Reads the saved settings again. The data of the pages is not read."))
                    .small()
                    .ghost()
                    .disabled(self.busy)
                    .on_click(cx.listener(|this, _, window, cx| this.reload(window, cx))),
            )
    }
}

impl Render for OpsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.loaded {
            return div().size_full().child(states::loading_state(cx));
        }
        let content = match self.section {
            OpsSection::Environments => self.render_environments(cx),
            OpsSection::Connection => div()
                .w_full()
                .flex()
                .flex_col()
                .gap_4()
                .child(self.render_nameservers(cx))
                .child(self.render_transport(cx)),
            OpsSection::Security => div()
                .w_full()
                .flex()
                .flex_col()
                .gap_4()
                .child(self.render_sign_in(cx))
                .child(self.render_credentials(cx)),
            OpsSection::Storage => self.render_storage(cx),
        };
        let gutter = page_gutter(window);
        // The recovery has no navigation beside it.
        let width = if self.security_only {
            window.viewport_size().width
        } else {
            ShellLayout::for_window(window).content_width(window, cx) + gutter * 2.
        };
        div().debug_selector(|| "ops-page-viewport".into()).size_full().child(
            div().size_full().overflow_y_scrollbar().child(
                // A scrolled column shrinks to its content without a definite width.
                div()
                    .w(width)
                    .px(gutter)
                    .pb_6()
                    .flex()
                    .flex_col()
                    .gap_4()
                    .when(!self.security_only, |view| view.child(self.render_tabs(cx)))
                    .children(self.render_draft_notice(cx))
                    .children(self.render_error(cx))
                    .child(content),
            ),
        )
    }
}
