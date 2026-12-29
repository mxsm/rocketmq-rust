// Copyright 2023 The RocketMQ Rust Authors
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

pub struct JavaStringHasher;

impl JavaStringHasher {
    /// Equals `String.hashCode()` in Java, which folds the UTF-16 code units.
    pub fn hash_str(s: &str) -> i32 {
        Self::extend(0, s)
    }

    /// Continues a hash: `extend(hash_str(a), b)` equals `hash_str` of `a` followed by `b`.
    pub fn extend(hash: i32, s: &str) -> i32 {
        if !s.is_ascii() {
            return s
                .encode_utf16()
                .fold(hash, |h, unit| h.wrapping_mul(31).wrapping_add(i32::from(unit)));
        }
        // Every ASCII byte is one code unit, so four of them fold in one step.
        let (words, rest) = s.as_bytes().as_chunks::<4>();
        let mut h = hash;
        for &[a, b, c, d] in words {
            let word = i32::from(a) * (31 * 31 * 31) + i32::from(b) * (31 * 31) + i32::from(c) * 31 + i32::from(d);
            h = h.wrapping_mul(31 * 31 * 31 * 31).wrapping_add(word);
        }
        for &byte in rest {
            h = h.wrapping_mul(31).wrapping_add(i32::from(byte));
        }
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hash_str_with_non_empty_string() {
        let result = JavaStringHasher::hash_str("hello");
        assert_eq!(result, 99162322);
    }

    #[test]
    fn ascii_and_unicode_texts_fold_their_utf16_code_units() {
        let ascii: String = (0..=127u8).rev().map(char::from).collect();
        for text in [ascii.as_str(), "Orders#7F0000010A2C18B4AAC2", "键🛒Orders", "Orders#é"] {
            for (end, _) in text.char_indices().chain([(text.len(), ' ')]) {
                let units = text[..end].encode_utf16();
                let expected = units.fold(0i32, |h, unit| h.wrapping_mul(31).wrapping_add(i32::from(unit)));
                assert_eq!(JavaStringHasher::hash_str(&text[..end]), expected, "{:?}", &text[..end]);
                let continued = JavaStringHasher::extend(expected, &text[end..]);
                assert_eq!(continued, JavaStringHasher::hash_str(text), "{:?}", &text[end..]);
            }
        }
    }

    #[test]
    fn hash_str_with_empty_string() {
        let result = JavaStringHasher::hash_str("");
        assert_eq!(result, 0);
    }

    #[test]
    fn hash_str_with_special_characters() {
        let result = JavaStringHasher::hash_str("!@#");
        assert_eq!(result, 33732);
    }

    #[test]
    fn hash_str_with_long_string() {
        let result = JavaStringHasher::hash_str("a".repeat(1000).as_str());
        assert_eq!(result, 904019584);
    }
}
