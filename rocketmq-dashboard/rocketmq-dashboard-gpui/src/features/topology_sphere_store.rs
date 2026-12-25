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

use super::node_name;
use crate::i18n::tr;
use std::sync::Arc;

use rocketmq_dashboard_common::{TopologyContext, TopologyLayout, TopologyNodeId, topology::sphere::*};

/// Geometry changes only on data, selection, viewport or explicit camera events.
/// This presentation owns no clock, background task, data source or separate selection.
pub(crate) struct TopologySphereStore {
    pub scene: SphereScene,
    pub camera: SphereCamera,
    pub viewport: SphereViewport,
    pub projection: Result<Arc<SphereProjection>, SphereUnavailable>,
    selected: Option<TopologyNodeId>,
    context: Option<TopologyContext>,
}
impl Default for TopologySphereStore {
    fn default() -> Self {
        Self {
            scene: SphereScene::default(),
            camera: SphereCamera::default(),
            viewport: SphereViewport::default(),
            projection: Err(SphereUnavailable::InvalidViewport),
            selected: None,
            context: None,
        }
    }
}
impl TopologySphereStore {
    pub fn rebuild(&mut self, layout: &TopologyLayout, selected: Option<&TopologyNodeId>, context: TopologyContext) {
        self.context = Some(context);
        self.scene = sphere_scene(layout);
        self.selected = selected.cloned();
        self.project();
    }
    pub fn set_viewport(&mut self, viewport: SphereViewport) -> bool {
        let viewport = if viewport.width.is_finite() && viewport.height.is_finite() {
            viewport
        } else {
            SphereViewport::default()
        };
        if self.viewport == viewport {
            return false;
        }
        self.viewport = viewport;
        self.project();
        true
    }
    pub fn turn(&mut self, direction: SphereTurn) {
        self.camera.turn(direction);
        self.project();
    }
    pub fn rotate(&mut self, yaw: f32, pitch: f32) {
        self.camera.rotate(yaw, pitch);
        self.project();
    }
    pub fn zoom(&mut self, direction: SphereZoom) {
        self.camera.zoom(direction);
        self.project();
    }
    pub fn focus(&mut self) {
        if let Some(selected) = &self.selected {
            self.camera.focus(&self.scene, selected);
            self.project();
        }
    }
    pub fn reset(&mut self) {
        self.camera = SphereCamera::default();
        self.project();
    }
    pub(super) fn refresh_labels(&mut self) {
        let Ok(projection) = &mut self.projection else { return };
        let projection = Arc::make_mut(projection);
        for label in &mut projection.labels {
            let Some(node) = projection.nodes.iter().find(|point| point.placed.node.id == label.id) else {
                continue;
            };
            let name = node_name(&label.id, &node.placed.node.label, self.context.as_ref());
            let mut chars = name.chars();
            let prefix = chars.by_ref().take(28).collect::<String>();
            label.text = format!(
                "{} · {}{}{}",
                tr(label.id.kind_label()),
                prefix,
                if chars.next().is_some() { "…" } else { "" },
                if node.placed.stale { tr(" · cached") } else { "" }
            );
        }
    }
    fn project(&mut self) {
        self.projection = project_sphere(&self.scene, self.camera, self.viewport, self.selected.as_ref()).map(Arc::new);
        if crate::i18n::Language::current() != crate::i18n::Language::English {
            self.refresh_labels();
        }
    }
}
