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

//! Proxy endpoint product workflow. Proxy health remains explicitly Unknown.

use gpui::{
    AppContext as _, Context, Div, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Task, Window, div, prelude::FluentBuilder as _,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _,
    button::ButtonVariants as _,
    input::{InputEvent, InputState},
    scroll::ScrollableElement as _,
};
use rocketmq_dashboard_common::{ConnectionScope, EndpointAvailability};

use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        dialog,
        endpoints::{self, EndpointRow, ReplacementForm},
        figures::fact,
        focus_button::{MainAction as _, focus_button},
        form_dialog::single_line,
        list_panel::card,
        states::{self, NoticeTone},
        status_badge::{self, BadgeTone},
        toast,
    },
    i18n::{tr, tr_format},
    infrastructure::config_store::DesktopConfig,
    services::{AppServices, ConfigMutation, ConfigUpdated},
    state::UiError,
    theme::ActivePalette as _,
};

/// What the consumer queries use after the current Proxy is removed.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Replacement {
    Proxy(String),
    NameServer(String),
    /// The removed endpoint was not in use.
    None,
}

/// Entity-owned Proxy page state.
pub struct ProxyView {
    services: AppServices,
    endpoint_input: Entity<InputState>,
    config: DesktopConfig,
    loaded: bool,
    busy: bool,
    error: Option<UiError>,
    task: Option<Task<()>>,
    _input: Subscription,
}

impl EventEmitter<ConfigUpdated> for ProxyView {}

impl ProxyView {
    /// Creates the page and its stable Proxy endpoint editor.
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let endpoint_input = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .placeholder("proxy.example:8080")
        });
        let input = cx.subscribe_in(
            &endpoint_input,
            window,
            |view: &mut Self, _, event, window, cx| match event {
                InputEvent::Change => cx.notify(),
                InputEvent::PressEnter { .. } => view.add_proxy(window, cx),
                _ => {}
            },
        );
        Self {
            config: services.connection_state().config,
            services,
            endpoint_input,
            loaded: false,
            busy: false,
            error: None,
            task: None,
            _input: input,
        }
    }

    /// Synchronizes after startup or a sibling update.
    pub fn sync_from_services(&mut self, cx: &mut Context<Self>) {
        self.config = self.services.connection_state().config;
        self.loaded = true;
        cx.notify();
    }

    /// Clears an obsolete recoverable operation error after a later configuration succeeds.
    pub fn clear_recoverable_error(&mut self, cx: &mut Context<Self>) {
        if self.error.take().is_some() {
            cx.notify();
        }
    }

    #[cfg(test)]
    pub fn set_recoverable_error_for_test(&mut self, error: UiError, cx: &mut Context<Self>) {
        self.error = Some(error);
        cx.notify();
    }

    #[cfg(test)]
    pub fn has_recoverable_error(&self) -> bool {
        self.error.is_some()
    }

    #[cfg(test)]
    pub fn add_proxy_for_test(&mut self, address: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::AddProxy(address.into()), false, window, cx);
    }

    fn add_proxy(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let address = self.endpoint_input.read(cx).value().to_string();
        if address.trim().is_empty() {
            return;
        }
        self.run_mutation(ConfigMutation::AddProxy(address), true, window, cx);
    }

    fn reload(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::Reload, false, window, cx);
    }

    /// The Proxy that the consumer queries use now.
    fn active(&self) -> Option<&str> {
        (self.config.scope == ConnectionScope::Proxy)
            .then_some(self.config.current_proxy.as_deref())
            .flatten()
    }

    fn request_switch(&mut self, address: String, window: &mut Window, cx: &mut Context<Self>) {
        let view = cx.entity().downgrade();
        dialog::Confirm::new(
            "Use this Proxy",
            "Consumer queries go through this Proxy. Pages that read only through the NameServer are not available until you return to it. Running reads are dropped. A write is never sent again.",
            "Use this Proxy",
        )
        .target(address.clone())
        .open(
            move |_, window, cx| {
                let address = address.clone();
                let _ = view.update(cx, |this, cx| {
                    this.run_mutation(ConfigMutation::SwitchProxy(address), false, window, cx);
                });
                true
            },
            window,
            cx,
        );
    }

    fn request_nameserver(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(nameserver) = self.config.current_nameserver.clone() else {
            return;
        };
        let view = cx.entity().downgrade();
        dialog::Confirm::new(
            "Return to the NameServer",
            "Consumer queries go to the Brokers that this NameServer lists. The Proxy endpoints stay saved. Running reads are dropped.",
            "Use NameServer",
        )
        .target(nameserver)
        .open(
            move |_, window, cx| {
                let _ = view.update(cx, |this, cx| {
                    this.run_mutation(ConfigMutation::UseNameServer, false, window, cx);
                });
                true
            },
            window,
            cx,
        );
    }

    fn request_remove(&mut self, address: String, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let view = cx.entity().downgrade();
        if self.active() != Some(address.as_str()) {
            dialog::Confirm::new(
                "Remove Proxy",
                "This environment no longer offers this endpoint.",
                "Remove",
            )
            .target(address.clone())
            .destructive()
            .open(
                move |_, window, cx| {
                    let address = address.clone();
                    let _ = view.update(cx, |this, cx| {
                        this.remove(address, Replacement::None, window, cx);
                    });
                    true
                },
                window,
                cx,
            );
            return;
        }
        let replacements = self.replacements(&address);
        if replacements.is_empty() {
            return;
        }
        let options = replacements
            .iter()
            .map(|replacement| match replacement {
                Replacement::Proxy(address) => tr_format!("Proxy %{address}", address = address).into(),
                Replacement::NameServer(address) => tr_format!("NameServer %{address}", address = address).into(),
                Replacement::None => tr("None").into(),
            })
            .collect();
        ReplacementForm::open(
            "Remove the current Proxy",
            address.clone(),
            "Consumer queries use the endpoint that you choose. Running reads are dropped. A write is never sent again.",
            options,
            move |choice, window, cx| {
                let Some(replacement) = replacements.get(choice).cloned() else {
                    return;
                };
                let _ = view.update(cx, |this, cx| {
                    this.remove(address.clone(), replacement, window, cx);
                });
            },
            window,
            cx,
        );
    }

    /// The other saved Proxy endpoints, then the selected NameServer.
    fn replacements(&self, address: &str) -> Vec<Replacement> {
        self.config
            .proxies
            .iter()
            .filter(|candidate| candidate.as_str() != address)
            .cloned()
            .map(Replacement::Proxy)
            .chain(self.config.current_nameserver.clone().map(Replacement::NameServer))
            .collect()
    }

    fn remove(&mut self, address: String, replacement: Replacement, window: &mut Window, cx: &mut Context<Self>) {
        let fallback_to_nameserver = matches!(replacement, Replacement::NameServer(_));
        let replacement = match replacement {
            Replacement::Proxy(address) => Some(address),
            Replacement::NameServer(_) | Replacement::None => None,
        };
        self.run_mutation(
            ConfigMutation::RemoveProxy {
                address,
                replacement,
                fallback_to_nameserver,
            },
            false,
            window,
            cx,
        );
    }

    fn run_mutation(
        &mut self,
        mutation: ConfigMutation,
        clear_input: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        self.busy = true;
        self.error = None;
        let services = self.services.clone();
        let request_revision = self.config.revision;
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let (progress, mut updates) = tokio::sync::mpsc::unbounded_channel();
            let mut operation = Box::pin(services.mutate_with_progress(mutation, progress));
            let result = loop {
                tokio::select! {
                    update = updates.recv() => {
                        if let Some(update) = update {
                            let _ = this.update_in(cx, |_this, _window, cx| {
                                cx.emit(update);
                                cx.notify();
                            });
                        }
                    }
                    result = &mut operation => break result,
                }
            };
            while let Ok(update) = updates.try_recv() {
                let _ = this.update_in(cx, |_this, _window, cx| {
                    cx.emit(update);
                    cx.notify();
                });
            }
            let current_revision = services.connection_state().config.revision;
            let _ = this.update_in(cx, |this, window, cx| {
                this.busy = false;
                let stale = match &result {
                    Ok(update) => update.config.revision != current_revision,
                    Err(_) => current_revision != request_revision,
                };
                if stale {
                    this.config = this.services.connection_state().config;
                    cx.notify();
                    return;
                }
                match result {
                    Ok(update) => {
                        this.config = update.config;
                        this.loaded = true;
                        this.error = update.connection_warning;
                        if clear_input {
                            this.endpoint_input
                                .update(cx, |input, cx| input.set_value("", window, cx));
                        }
                        toast::ToastHost::success("Proxy configuration updated", window, cx);
                    }
                    Err(error) => {
                        this.error = Some(error);
                        this.endpoint_input.update(cx, |input, cx| input.focus(window, cx));
                    }
                }
                cx.notify();
            });
        }));
        cx.notify();
    }
}

impl ProxyView {
    fn render_scope(&self, cx: &mut Context<Self>) -> Div {
        let proxy = self.config.scope == ConnectionScope::Proxy;
        let nameserver = self.config.current_nameserver.as_deref();
        let source = match (proxy, self.active()) {
            (true, Some(address)) => tr_format!("Proxy %{address}", address = address),
            (true, None) => tr("No Proxy selected").to_owned(),
            (false, _) => tr_format!(
                "Brokers listed by NameServer %{address}",
                address = nameserver.unwrap_or_else(|| tr("not selected"))
            ),
        };
        let direct = nameserver.map_or_else(
            || tr("Not configured").to_owned(),
            |address| tr_format!("Brokers listed by NameServer %{address}", address = address),
        );
        let back = proxy.then(|| {
            focus_button("proxy-use-nameserver")
                .debug_selector(|| "proxy-use-nameserver".into())
                .label(tr("Return to the NameServer…"))
                .small()
                .outline()
                .disabled(self.busy || nameserver.is_none())
                .on_click(cx.listener(|this, _, window, cx| this.request_nameserver(window, cx)))
                .into_any_element()
        });
        let body = div()
            .p_4()
            .flex()
            .flex_col()
            .gap_3()
            .when(proxy && self.active().is_none(), |body| {
                body.child(states::notice(
                    NoticeTone::Warning,
                    tr("No Proxy is selected. Consumer queries never fall back to the NameServer on their own."),
                    cx,
                ))
            })
            .child(fact(tr("Consumer list, clients and progress"), source, cx))
            .child(fact(tr("Configuration, diagnostics and other pages"), direct, cx))
            .when(proxy, |body| {
                body.child(fact(
                    tr("Not available"),
                    tr("Consumer changes, topology, producers, messages, traces, dead letters and access control"),
                    cx,
                ))
            });
        card(
            "Query scope",
            "Where this environment reads from. It changes only when you choose another endpoint.",
            back,
            body,
            cx,
        )
        .debug_selector(|| "proxy-scope".into())
    }

    fn render_endpoints(&self, cx: &mut Context<Self>) -> Div {
        let health = self.services.connection_state().health;
        let active = self.active();
        let rows = self.config.proxies.iter().enumerate().map(|(index, address)| {
            let current = active == Some(address.as_str());
            let failed = health.as_ref().filter(|health| {
                current && &health.endpoint == address && health.availability == EndpointAvailability::Unavailable
            });
            let (label, tone) = if failed.is_some() {
                ("Unavailable", BadgeTone::Danger)
            } else {
                ("Not checked", BadgeTone::Neutral)
            };
            let switch = {
                let address = address.clone();
                focus_button(("switch-proxy", index))
                    .debug_selector(move || format!("switch-proxy-{index}"))
                    .label(tr("Set current…"))
                    .small()
                    .outline()
                    .disabled(self.busy)
                    .on_click(cx.listener(move |this, _, window, cx| this.request_switch(address.clone(), window, cx)))
            };
            let remove = {
                let blocked = current && self.replacements(address).is_empty();
                let address = address.clone();
                focus_button(("remove-proxy", index))
                    .debug_selector(move || format!("remove-proxy-{index}"))
                    .label(tr("Remove…"))
                    .small()
                    .outline()
                    .danger()
                    .disabled(self.busy || blocked)
                    .on_click(cx.listener(move |this, _, window, cx| this.request_remove(address.clone(), window, cx)))
            };
            EndpointRow {
                address: address.clone(),
                current,
                status: status_badge::dot(tr(label), tone, cx).into_any_element(),
                note: failed
                    .and_then(|health| health.failure_summary.as_deref())
                    .map(|summary| tr(summary).to_owned()),
                actions: if current { vec![remove] } else { vec![switch, remove] },
            }
        });
        let empty = self.endpoint_input.read(cx).value().trim().is_empty();
        let editor = endpoints::editor(
            &self.endpoint_input,
            self.busy,
            vec![
                focus_button("add-proxy")
                    .debug_selector(|| "add-proxy".into())
                    .label(tr("Add"))
                    .main_action()
                    .disabled(self.busy || empty)
                    .on_click(cx.listener(|this, _, window, cx| this.add_proxy(window, cx))),
                focus_button("reset-proxy-draft")
                    .debug_selector(|| "reset-proxy-draft".into())
                    .label(tr("Reset"))
                    .ghost()
                    .disabled(self.busy || empty)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.endpoint_input
                            .update(cx, |input, cx| input.set_value("", window, cx));
                    })),
            ],
        );
        let content = if self.config.proxies.is_empty() {
            states::empty_state(
                tr("No Proxy configured"),
                tr("Add an endpoint as host:port. The queries do not use it until you set it as the current one."),
                cx,
            )
        } else {
            endpoints::rows("proxy", rows, cx)
        };
        let body = div()
            .child(div().p_4().border_b_1().border_color(cx.palette().rule).child(editor))
            .child(content);
        let reload = focus_button("reload-proxy")
            .debug_selector(|| "reload-proxy".into())
            .icon(IconName::Redo)
            .label(tr("Reload configuration"))
            .tooltip(tr("Reads the saved settings again. The data of the pages is not read."))
            .small()
            .ghost()
            .disabled(self.busy)
            .on_click(cx.listener(|this, _, window, cx| this.reload(window, cx)));
        card(
            "Proxy endpoints",
            "The Dashboard does not check whether a Proxy answers. A failed consumer query shows its own reason.",
            Some(reload.into_any_element()),
            body,
            cx,
        )
    }
}

impl Render for ProxyView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.loaded {
            return div().size_full().child(states::loading_state(cx));
        }
        let gutter = page_gutter(window);
        let width = ShellLayout::for_window(window).content_width(window, cx) + gutter * 2.;
        let page = div()
            // A scrolled column shrinks to its content without a definite width.
            .w(width)
            .px(gutter)
            .pb_6()
            .flex()
            .flex_col()
            .gap_4()
            .children(self.error.as_ref().map(|error| {
                states::notice(NoticeTone::Danger, error.localized_summary(), cx)
                    .debug_selector(|| "proxy-error".into())
                    .when(error.is_retryable(), |notice| {
                        notice.child(
                            focus_button("proxy-error-reload")
                                .debug_selector(|| "proxy-error-reload".into())
                                .label(tr("Reload configuration"))
                                .small()
                                .outline()
                                .disabled(self.busy)
                                .on_click(cx.listener(|this, _, window, cx| this.reload(window, cx))),
                        )
                    })
            }))
            .child(self.render_scope(cx))
            .child(self.render_endpoints(cx));
        div()
            .size_full()
            .child(div().size_full().overflow_y_scrollbar().child(page))
    }
}

#[cfg(test)]
#[path = "proxy_tests.rs"]
mod tests;
