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

//! Project artwork and the bundled component icons.
//!
//! Project files live under `rocketmq/`. Every other path goes to the component library, so both
//! sources work offline and cannot replace each other.

use std::borrow::Cow;

use gpui::{AssetSource, SharedString};
use gpui_component::{IconNamed, ThemeMode};
use gpui_component_assets::Assets as ComponentAssets;

/// The application mark at the size used inside the window.
pub(crate) const APP_MARK: &str = "rocketmq/app-icon.png";

const PROJECT_ROOT: &str = "rocketmq/";

macro_rules! project_assets {
    ($($path:literal => $file:literal),+ $(,)?) => {
        const PROJECT_ASSETS: &[(&str, &[u8])] = &[
            $((concat!("rocketmq/", $path), include_bytes!(concat!("../assets/", $file)))),+
        ];
    };
}

project_assets! {
    "app-icon.png" => "app-icon-128.png",
    "artwork/broker-dark.svg" => "artwork/broker-dark.svg",
    "artwork/broker-light.svg" => "artwork/broker-light.svg",
    "artwork/topic-dark.svg" => "artwork/topic-dark.svg",
    "artwork/topic-light.svg" => "artwork/topic-light.svg",
    "artwork/consumer-dark.svg" => "artwork/consumer-dark.svg",
    "artwork/consumer-light.svg" => "artwork/consumer-light.svg",
    "artwork/backlog-dark.svg" => "artwork/backlog-dark.svg",
    "artwork/backlog-light.svg" => "artwork/backlog-light.svg",
    "icons/bell-ring.svg" => "icons/bell-ring.svg",
    "icons/cable.svg" => "icons/cable.svg",
    "icons/history.svg" => "icons/history.svg",
    "icons/layers.svg" => "icons/layers.svg",
    "icons/log-out.svg" => "icons/log-out.svg",
    "icons/mail-warning.svg" => "icons/mail-warning.svg",
    "icons/network.svg" => "icons/network.svg",
    "icons/radio-tower.svg" => "icons/radio-tower.svg",
    "icons/route.svg" => "icons/route.svg",
    "icons/scroll-text.svg" => "icons/scroll-text.svg",
    "icons/server.svg" => "icons/server.svg",
    "icons/shield-check.svg" => "icons/shield-check.svg",
    "icons/users.svg" => "icons/users.svg",
}

/// Serves project files first and the component icons for all other paths.
pub(crate) struct DashboardAssets;

impl AssetSource for DashboardAssets {
    fn load(&self, path: &str) -> gpui::Result<Option<Cow<'static, [u8]>>> {
        if path.starts_with(PROJECT_ROOT) {
            return Ok(PROJECT_ASSETS
                .iter()
                .find(|(name, _)| *name == path)
                .map(|(_, bytes)| Cow::Borrowed(*bytes)));
        }
        ComponentAssets.load(path)
    }

    fn list(&self, path: &str) -> gpui::Result<Vec<SharedString>> {
        let mut names = ComponentAssets.list(path)?;
        names.extend(
            PROJECT_ASSETS
                .iter()
                .filter(|(name, _)| name.starts_with(path))
                .map(|(name, _)| SharedString::new_static(name)),
        );
        Ok(names)
    }
}

/// Line icons that the component library does not bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DashboardIcon {
    BellRing,
    Cable,
    History,
    Layers,
    MailWarning,
    Network,
    RadioTower,
    Route,
    LogOut,
    ScrollText,
    Server,
    ShieldCheck,
    Users,
}

#[cfg(test)]
impl DashboardIcon {
    const ALL: [Self; Self::Users as usize + 1] = [
        Self::BellRing,
        Self::Cable,
        Self::History,
        Self::Layers,
        Self::MailWarning,
        Self::Network,
        Self::RadioTower,
        Self::Route,
        Self::LogOut,
        Self::ScrollText,
        Self::Server,
        Self::ShieldCheck,
        Self::Users,
    ];
}

impl IconNamed for DashboardIcon {
    fn path(self) -> SharedString {
        SharedString::new_static(match self {
            Self::BellRing => "rocketmq/icons/bell-ring.svg",
            Self::Cable => "rocketmq/icons/cable.svg",
            Self::History => "rocketmq/icons/history.svg",
            Self::Layers => "rocketmq/icons/layers.svg",
            Self::MailWarning => "rocketmq/icons/mail-warning.svg",
            Self::Network => "rocketmq/icons/network.svg",
            Self::RadioTower => "rocketmq/icons/radio-tower.svg",
            Self::Route => "rocketmq/icons/route.svg",
            Self::LogOut => "rocketmq/icons/log-out.svg",
            Self::ScrollText => "rocketmq/icons/scroll-text.svg",
            Self::Server => "rocketmq/icons/server.svg",
            Self::ShieldCheck => "rocketmq/icons/shield-check.svg",
            Self::Users => "rocketmq/icons/users.svg",
        })
    }
}

/// Illustrations of the four overview metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetricArt {
    Broker,
    Topic,
    Consumer,
    Backlog,
}

impl MetricArt {
    pub(crate) const fn path(self, mode: ThemeMode) -> &'static str {
        match (self, mode) {
            (Self::Broker, ThemeMode::Dark) => "rocketmq/artwork/broker-dark.svg",
            (Self::Broker, ThemeMode::Light) => "rocketmq/artwork/broker-light.svg",
            (Self::Topic, ThemeMode::Dark) => "rocketmq/artwork/topic-dark.svg",
            (Self::Topic, ThemeMode::Light) => "rocketmq/artwork/topic-light.svg",
            (Self::Consumer, ThemeMode::Dark) => "rocketmq/artwork/consumer-dark.svg",
            (Self::Consumer, ThemeMode::Light) => "rocketmq/artwork/consumer-light.svg",
            (Self::Backlog, ThemeMode::Dark) => "rocketmq/artwork/backlog-dark.svg",
            (Self::Backlog, ThemeMode::Light) => "rocketmq/artwork/backlog-light.svg",
        }
    }

    /// A related line icon for the case that the illustration cannot be drawn.
    pub(crate) const fn icon(self) -> DashboardIcon {
        match self {
            Self::Broker => DashboardIcon::Server,
            Self::Topic => DashboardIcon::Layers,
            Self::Consumer => DashboardIcon::Users,
            Self::Backlog => DashboardIcon::MailWarning,
        }
    }
}

#[cfg(test)]
mod tests {
    use gpui::AssetSource as _;
    use gpui_component::{IconName, IconNamed as _, ThemeMode};

    use super::{APP_MARK, DashboardAssets, DashboardIcon, MetricArt, PROJECT_ASSETS};

    fn load(path: &str) -> Vec<u8> {
        DashboardAssets
            .load(path)
            .unwrap()
            .unwrap_or_else(|| panic!("missing asset {path}"))
            .into_owned()
    }

    #[test]
    fn project_files_and_component_icons_are_both_embedded() {
        assert!(load(APP_MARK).starts_with(b"\x89PNG"));
        for art in [
            MetricArt::Broker,
            MetricArt::Topic,
            MetricArt::Consumer,
            MetricArt::Backlog,
        ] {
            let [light, dark] = [ThemeMode::Light, ThemeMode::Dark].map(|mode| load(art.path(mode)));
            assert_ne!(light, dark, "{art:?} needs one drawing for each theme");
            assert!(String::from_utf8(light).unwrap().contains("viewBox=\"0 0 128 104\""));
            assert!(load(&art.icon().path()).starts_with(b"<svg"));
        }
        assert!(load(&IconName::LayoutDashboard.path()).starts_with(b"<svg"));
        for icon in DashboardIcon::ALL {
            assert!(load(&icon.path()).starts_with(b"<svg"), "{icon:?}");
        }
    }

    #[test]
    fn an_unknown_project_path_is_absent_and_listing_covers_both_sources() {
        assert!(DashboardAssets.load("rocketmq/artwork/absent.svg").unwrap().is_none());
        let project = DashboardAssets.list("rocketmq/").unwrap();
        assert_eq!(project.len(), PROJECT_ASSETS.len());
        assert!(!DashboardAssets.list("icons/").unwrap().is_empty());
    }
}
