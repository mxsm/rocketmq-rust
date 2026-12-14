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

use std::collections::HashSet;

const INLINE: usize = 12;

/// Half-open byte ranges for a valid UTF-8 key and value in the logical base plus tail.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Span {
    pub key: u16,
    pub sep: u16,
    pub end: u16,
}

impl Span {
    pub fn key_len(self) -> usize {
        usize::from(self.sep - self.key)
    }

    pub fn value_if_key_matches<'a>(self, key: &[u8], text: &'a str, offset: u16) -> Option<&'a str> {
        let start = usize::from(self.key - offset);
        let sep = usize::from(self.sep - offset);
        (&text.as_bytes()[start..sep] == key).then(|| &text[sep + 1..usize::from(self.end - offset)])
    }
}

#[derive(Clone)]
pub(super) enum Index {
    Inline {
        len: u8,
        items: [Span; INLINE],
    },
    Heap {
        items: Vec<Span>,
        /// A clear bit rules out duplicate base keys with that signature.
        repeated: u64,
    },
}

impl Default for Index {
    fn default() -> Self {
        Self::Inline {
            len: 0,
            items: [Span::default(); INLINE],
        }
    }
}

impl Index {
    pub fn as_slice(&self) -> &[Span] {
        match self {
            Self::Inline { len, items } => &items[..usize::from(*len)],
            Self::Heap { items, .. } => items,
        }
    }

    pub fn as_mut_slice(&mut self) -> &mut [Span] {
        match self {
            Self::Inline { len, items } => &mut items[..usize::from(*len)],
            Self::Heap { items, .. } => items,
        }
    }

    #[inline]
    pub fn push(&mut self, span: Span, remaining_bytes: usize) {
        match self {
            Self::Inline { len, items } if usize::from(*len) < INLINE => {
                items[usize::from(*len)] = span;
                *len += 1;
            }
            Self::Inline { items, .. } => *self = Self::spill(items, span, remaining_bytes),
            Self::Heap { items, .. } => items.push(span),
        }
    }

    /// Moves a full inline index to the heap.
    ///
    /// Kept out of line so that the parse loop's per-entry closure, which calls `push`, stays
    /// small enough to inline. With this path inlined, the compiler outlined that closure and
    /// parsing became a call per entry.
    #[cold]
    #[inline(never)]
    fn spill(items: &[Span; INLINE], span: Span, remaining_bytes: usize) -> Self {
        let mut heap = Vec::with_capacity(INLINE + 1 + remaining_bytes / 8 + 4);
        heap.extend_from_slice(items);
        heap.push(span);
        // Appending to a previously inline index has no base collision history.
        // A complete base scan supplies its actual mask after indexing.
        Self::Heap {
            items: heap,
            repeated: u64::MAX,
        }
    }

    pub fn retain(&mut self, mut keep: impl FnMut(Span) -> bool) {
        match self {
            Self::Inline { len, items } => {
                let mut live = 0;
                for i in 0..usize::from(*len) {
                    if keep(items[i]) {
                        items[live] = items[i];
                        live += 1;
                    }
                }
                *len = live as u8;
            }
            Self::Heap { items, .. } => items.retain(|span| keep(*span)),
        }
    }
}

/// The caller has discarded empty keys before computing the signature.
#[inline]
pub(super) fn signature(key: &[u8]) -> u64 {
    let len = key.len();
    let sample = u32::from_le_bytes([len as u8, key[0], key[len / 2], key[len - 1]]);
    1 << (sample.wrapping_mul(0x9e37_79b1) >> 26)
}

/// Invokes `entry` for each Java-visible pair, including duplicates. All offsets are
/// UTF-8 boundaries because the separators are single-byte ASCII characters.
pub(super) fn scan(text: &str, mut entry: impl FnMut(usize, usize, usize)) {
    let mut start = 0;
    let mut separator = None;
    {
        let mut visit = |position, byte| match byte {
            1 if separator.is_none() => separator = Some(position),
            2 => {
                if let Some(sep) = separator.take() {
                    if start < sep && sep + 1 < position {
                        entry(start, sep, position);
                    }
                }
                start = position + 1;
            }
            _ => {}
        };
        let (words, rest) = text.as_bytes().as_chunks::<8>();
        for (i, word) in words.iter().enumerate() {
            let n = u64::from_le_bytes(*word);
            // Borrow flags may include an adjacent byte; visit checks the actual byte.
            let mut matches = n.wrapping_sub(0x0303_0303_0303_0303) & !n & 0x8080_8080_8080_8080;
            while matches != 0 {
                let lane = (matches.trailing_zeros() / 8) as usize;
                visit(i * 8 + lane, word[lane]);
                matches &= matches - 1;
            }
        }
        for (i, byte) in rest.iter().enumerate() {
            visit(words.len() * 8 + i, *byte);
        }
    }
    if let Some(sep) = separator {
        if start < sep && sep + 1 < text.len() {
            entry(start, sep, text.len());
        }
    }
}

/// Only computed when the base index has colliding signature bits.
pub(super) enum Hidden {
    Small(u64),
    Large(Vec<bool>),
}

impl Hidden {
    pub fn duplicates(text: &str, base: &[Span]) -> Self {
        let key = |i: usize| &text[usize::from(base[i].key)..usize::from(base[i].sep)];
        if base.len() <= 64 {
            // At most 64 visible positions fit in the mask. Keep only the latest position
            // for each distinct key, linked to the other keys in its hash bucket.
            const END: u8 = 64;
            const BUCKETS: usize = 128;
            let mut heads = [END; BUCKETS];
            let mut next = [END; 64];
            let mut hidden = 0;
            'entries: for i in (0..base.len()).rev() {
                let name = key(i);
                let hash = name
                    .bytes()
                    .fold(0x811c_9dc5u32, |h, b| (h ^ u32::from(b)).wrapping_mul(0x0100_0193));
                let head = &mut heads[hash as usize & (BUCKETS - 1)];
                let mut entry = *head;
                while entry != END {
                    let j = usize::from(entry);
                    if key(j) == name {
                        hidden |= 1 << i;
                        continue 'entries;
                    }
                    entry = next[j];
                }
                next[i] = *head;
                *head = i as u8;
            }
            Self::Small(hidden)
        } else {
            let mut seen = HashSet::with_capacity(base.len());
            let mut hidden = vec![false; base.len()];
            for i in (0..base.len()).rev() {
                hidden[i] = !seen.insert(key(i));
            }
            Self::Large(hidden)
        }
    }

    pub fn contains(&self, i: usize) -> bool {
        match self {
            Self::Small(bits) => i < 64 && bits & (1 << i) != 0,
            Self::Large(bits) => bits.get(i).copied().unwrap_or_default(),
        }
    }
}
