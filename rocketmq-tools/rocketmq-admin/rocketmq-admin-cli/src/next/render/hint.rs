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

//! A suggestion carries arguments, never shell text. Only a user can turn
//! an undo preview into a write at a subsequent, independent confirmation.

use std::fmt::Write;
use std::path::Path;

use serde::Serialize;

use super::shell_word;
use crate::next::target::hint_option;

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum Effect {
    Read,
    Preview,
}

#[derive(Serialize)]
pub(in crate::next) struct Hint {
    argv: Vec<String>,
    effect: Effect,
    pub(super) why: &'static str,
}

impl Hint {
    pub(in crate::next) fn read(mut args: Vec<String>, why: &'static str) -> Self {
        args.insert(0, "rocketmq-rs".into());
        Self {
            argv: args,
            effect: Effect::Read,
            why,
        }
    }

    pub(in crate::next) fn undo(id: &str) -> Option<Self> {
        if id.len() != 8 || !id.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')) {
            return None;
        }
        Some(Self {
            argv: vec!["rocketmq-rs".into(), "undo".into(), format!("op/{id}")],
            effect: Effect::Preview,
            why: "Preview restoring consumption and check the recorded fields against the current values.",
        })
    }

    pub(in crate::next) fn context_file(mut self, path: Option<&Path>) -> Option<Self> {
        if let Some(path) = path {
            hint_option(&mut self.argv, "--context-file", path.to_str()?)?;
        }
        Some(self)
    }

    pub(super) fn target(&mut self, args: Vec<String>) {
        self.argv.extend(args);
    }

    pub(in crate::next) fn command(&self) -> String {
        command(&self.argv)
    }

    pub(in crate::next) fn write_next(&self, text: &mut String) {
        let _ = writeln!(text, "Next  {}", self.command());
    }
}

pub(in crate::next) fn command(args: &[String]) -> String {
    args.iter().map(|part| shell_word(part)).collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_uses_the_full_receipt_id_and_preserves_one_literal_path_argument() {
        for invalid in ["", "123", "feedface0", "1234abcd --apply", "abc/defg"] {
            assert!(Hint::undo(invalid).is_none());
        }
        let hint = Hint::undo("feed1234")
            .unwrap()
            .context_file(Some(Path::new("a b/config.toml")))
            .unwrap();
        assert_eq!(
            hint.command(),
            "rocketmq-rs undo op/feed1234 --context-file 'a b/config.toml'"
        );
        let doc = serde_json::to_value(hint).unwrap();
        assert_eq!(doc["effect"], "preview");
        assert_eq!(doc["argv"][4], "a b/config.toml");
        assert!(
            Hint::undo("feed1234")
                .unwrap()
                .context_file(Some(Path::new("config\nfile")))
                .is_none()
        );
    }
}
