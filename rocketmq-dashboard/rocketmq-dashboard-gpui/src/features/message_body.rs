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
//! The bounded preview of one message body.
//!
//! A body can have one line of 256 KiB or many thousands of lines. The preview splits it into
//! short pieces and draws only those that are visible.

use std::{ops::Range, rc::Rc};

use gpui::{App, IntoElement, ListAlignment, ListState, ParentElement as _, Styled as _, div, list, px};
use gpui_component::{ActiveTheme as _, scroll::ScrollableElement as _};
use rocketmq_dashboard_common::{MESSAGE_BODY_MAX_BYTES, MessagePayload};

use crate::theme::ActivePalette as _;

/// Longest piece in bytes. The text layout works on a whole piece.
const PIECE: usize = 1024;

pub(super) struct BodyView {
    preview: BodyPreview,
    formatted: bool,
    pieces: Rc<[Range<usize>]>,
    list: ListState,
}

impl BodyView {
    pub(super) fn from_payload(payload: &MessagePayload) -> Self {
        let preview = BodyPreview::from_payload(payload);
        let formatted = preview.pretty.is_some();
        let mut view = Self {
            preview,
            formatted,
            pieces: Rc::from([]),
            list: ListState::new(0, ListAlignment::Top, px(200.)),
        };
        view.split();
        view
    }

    fn split(&mut self) {
        self.pieces = pieces(self.text());
        self.list.reset(self.pieces.len());
    }

    /// Shows the original text instead of the formatted JSON, or the other way round.
    pub(super) fn toggle_format(&mut self) {
        if self.preview.pretty.is_some() {
            self.formatted = !self.formatted;
            self.split();
        }
    }

    /// Returns the text on screen.
    pub(super) fn text(&self) -> &Rc<str> {
        match &self.preview.pretty {
            Some(pretty) if self.formatted => pretty,
            _ => &self.preview.raw,
        }
    }

    pub(super) fn is_json(&self) -> bool {
        self.preview.pretty.is_some()
    }

    pub(super) fn is_formatted(&self) -> bool {
        self.formatted
    }

    pub(super) fn is_utf8(&self) -> bool {
        self.preview.utf8
    }

    pub(super) fn is_limited(&self) -> bool {
        self.preview.limited
    }

    /// Fills the space of its parent and scrolls inside of it.
    pub(super) fn render(&self, cx: &App) -> impl IntoElement + use<> {
        let (text, pieces) = (self.text().clone(), self.pieces.clone());
        div()
            .size_full()
            .relative()
            .text_xs()
            .font_family(cx.theme().mono_font_family.clone())
            .text_color(cx.palette().text)
            .child(
                list(self.list.clone(), move |index, _, _| {
                    let piece = pieces.get(index).map_or("", |piece| &text[piece.clone()]);
                    div()
                        .w_full()
                        .px_3()
                        .min_h(px(18.))
                        .whitespace_normal()
                        .child(piece.to_owned())
                        .into_any_element()
                })
                .size_full()
                .py_2(),
            )
            .vertical_scrollbar(&self.list)
    }
}

/// Returns the lines of a text without their line ends. A long line has several pieces.
fn pieces(text: &str) -> Rc<[Range<usize>]> {
    let mut pieces = Vec::new();
    let mut start = 0;
    for line in text.split_inclusive('\n') {
        let end = start + line.trim_end_matches(['\n', '\r']).len();
        let mut from = start;
        while end - from > PIECE {
            let to = text.floor_char_boundary(from + PIECE);
            pieces.push(from..to);
            from = to;
        }
        pieces.push(from..end);
        start += line.len();
    }
    pieces.into()
}

struct BodyPreview {
    raw: Rc<str>,
    pretty: Option<Rc<str>>,
    utf8: bool,
    limited: bool,
}

impl BodyPreview {
    fn from_payload(payload: &MessagePayload) -> Self {
        let utf8 = std::str::from_utf8(payload.body()).is_ok();
        let mut raw = String::from_utf8_lossy(payload.body()).into_owned();
        let mut limited = raw.len() > MESSAGE_BODY_MAX_BYTES;
        raw.truncate(raw.floor_char_boundary(MESSAGE_BODY_MAX_BYTES));
        let pretty = if utf8 && !payload.body_truncated {
            serde_json::from_slice::<serde_json::Value>(payload.body())
                .ok()
                .and_then(|value| serde_json::to_string_pretty(&value).ok())
                .map(|mut text| {
                    if text.len() > MESSAGE_BODY_MAX_BYTES {
                        limited = true;
                        text.truncate(text.floor_char_boundary(MESSAGE_BODY_MAX_BYTES));
                    }
                    text.into()
                })
        } else {
            None
        };
        Self {
            raw: raw.into(),
            pretty,
            utf8,
            limited,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::messages::test_support::row;
    use std::collections::BTreeMap;

    #[test]
    fn message_body_preview_formats_json_preserves_text_and_bounds_lossy_or_expanded_output() {
        let json = MessagePayload::bounded(row().identity, br#"{"key":[1,2]}"#.to_vec(), BTreeMap::new());
        let preview = BodyPreview::from_payload(&json);
        assert!(preview.pretty.unwrap().contains('\n'));
        assert_eq!(&*preview.raw, r#"{"key":[1,2]}"#);
        let text = MessagePayload::bounded(row().identity, b"plain\ntext".to_vec(), BTreeMap::new());
        let preview = BodyPreview::from_payload(&text);
        assert!(preview.pretty.is_none());
        assert_eq!(&*preview.raw, "plain\ntext");
        let binary = MessagePayload::bounded(row().identity, vec![0xff; MESSAGE_BODY_MAX_BYTES + 1], BTreeMap::new());
        let preview = BodyPreview::from_payload(&binary);
        assert!(!preview.utf8);
        assert!(preview.limited);
        assert!(preview.raw.len() <= MESSAGE_BODY_MAX_BYTES);
        assert!(preview.pretty.is_none());
    }

    #[test]
    fn pieces_are_short_and_keep_every_character_of_every_line() {
        let long = "\u{4e2d}".repeat(PIECE);
        let text = format!("one\r\n\n{long}\nlast");
        let pieces = pieces(&text);
        assert!(pieces.iter().all(|piece| piece.len() <= PIECE));
        let lines: Vec<_> = pieces.iter().map(|piece| &text[piece.clone()]).collect();
        assert_eq!((lines[0], lines[1], lines[lines.len() - 1]), ("one", "", "last"));
        assert_eq!(lines[2..lines.len() - 1].concat(), long);
    }

    #[test]
    fn the_format_changes_the_text_on_screen_and_a_plain_text_has_only_one() {
        let payload = |body: &[u8]| MessagePayload::bounded(row().identity, body.to_vec(), BTreeMap::new());
        let mut json = BodyView::from_payload(&payload(br#"{"a":1}"#));
        assert!(json.is_formatted());
        assert_eq!(json.list.item_count(), 3);
        json.toggle_format();
        assert_eq!((&**json.text(), json.list.item_count()), (r#"{"a":1}"#, 1));
        let mut plain = BodyView::from_payload(&payload(b"plain"));
        plain.toggle_format();
        assert!(!plain.is_formatted());
        assert_eq!(&**plain.text(), "plain");
    }
}
