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

use std::collections::BTreeMap;
use std::collections::HashMap;

use cheetah_string::CheetahString;

/// Encodes an integer as decimal message-property text.
#[inline]
pub fn cheetah_from_integer(value: impl itoa::Integer) -> CheetahString {
    CheetahString::from_slice(itoa::Buffer::new().format(value))
}

pub struct StringUtils;

impl StringUtils {
    #[inline]
    pub fn is_not_empty_str(s: Option<&str>) -> bool {
        s.is_some_and(|s| !s.is_empty())
    }

    #[inline]
    pub fn is_not_empty_string(s: Option<&String>) -> bool {
        s.is_some_and(|s| !s.is_empty())
    }

    #[inline]
    pub fn is_not_empty_ch_string(s: Option<&CheetahString>) -> bool {
        s.is_some_and(|s| !s.is_empty())
    }

    pub fn parse_delay_level(level_string: &str) -> Result<(BTreeMap<i32, i64>, i32), String> {
        let time_unit_table = HashMap::from([
            ('s', 1000),
            ('m', 1000 * 60),
            ('h', 1000 * 60 * 60),
            ('d', 1000 * 60 * 60 * 24),
        ]);

        let mut delay_level_table = BTreeMap::new();

        let mut max_delay_level = 0;

        for (i, value) in level_string.split_whitespace().enumerate() {
            let ch = value.chars().next_back().ok_or_else(|| "Empty time unit".to_string())?;
            let tu: i64 = *time_unit_table.get(&ch).ok_or(format!("Unknown time unit: {ch}"))?;

            let level = i as i32 + 1;
            if level > max_delay_level {
                max_delay_level = level;
            }

            let num_str = &value[0..value.len() - 1];
            let num = num_str.parse::<i64>().map_err(|e| e.to_string())?;
            let delay_time_millis = tu
                .checked_mul(num)
                .ok_or_else(|| format!("Delay level milliseconds overflow: {num}{ch}"))?;
            delay_level_table.insert(level, delay_time_millis);
        }

        if delay_level_table.is_empty() {
            return Err("Empty time unit".to_string());
        }
        Ok((delay_level_table, max_delay_level))
    }
}

#[cfg(test)]
mod tests {
    use super::cheetah_from_integer;
    use super::StringUtils;

    #[test]
    fn integer_text_matches_decimal_display() {
        for value in [i128::MIN, i64::MIN.into(), -1, 0, i64::MAX.into(), i128::MAX] {
            assert_eq!(cheetah_from_integer(value).as_str(), value.to_string());
        }
        assert_eq!(cheetah_from_integer(u128::MAX).as_str(), u128::MAX.to_string());
    }

    #[test]
    fn is_not_empty_str_with_some_non_empty_str() {
        assert!(StringUtils::is_not_empty_str(Some("hello")));
    }

    #[test]
    fn is_not_empty_str_with_some_empty_str() {
        assert!(!StringUtils::is_not_empty_str(Some("")));
    }

    #[test]
    fn is_not_empty_str_with_none() {
        assert!(!StringUtils::is_not_empty_str(None));
    }

    #[test]
    fn is_not_empty_string_with_some_non_empty_string() {
        assert!(StringUtils::is_not_empty_string(Some(&"hello".to_string())));
    }

    #[test]
    fn is_not_empty_string_with_some_empty_string() {
        assert!(!StringUtils::is_not_empty_string(Some(&"".to_string())));
    }

    #[test]
    fn is_not_empty_string_with_none() {
        assert!(!StringUtils::is_not_empty_string(None));
    }

    #[test]
    fn parse_delay_level_with_valid_input() {
        let result = StringUtils::parse_delay_level("1s 2m 3h 4d").unwrap();
        let (delay_level_table, max_delay_level) = result;
        assert_eq!(delay_level_table[&1], 1000);
        assert_eq!(delay_level_table[&2], 2 * 60 * 1000);
        assert_eq!(delay_level_table[&3], 3 * 60 * 60 * 1000);
        assert_eq!(delay_level_table[&4], 4 * 24 * 60 * 60 * 1000);
        assert_eq!(max_delay_level, 4);
    }

    #[test]
    fn parse_delay_level_with_unknown_time_unit() {
        let result = StringUtils::parse_delay_level("1x");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), "Unknown time unit: x");
    }

    #[test]
    fn parse_delay_level_with_invalid_number() {
        let result = StringUtils::parse_delay_level("1s 2m 3h 4d 5z");
        assert!(result.is_err());
        assert_eq!(result.err().unwrap(), "Unknown time unit: z");
    }

    #[test]
    fn parse_delay_level_ignores_separator_whitespace() {
        let (levels, max_level) = StringUtils::parse_delay_level("  1s   5s\t2m  ").unwrap();

        assert_eq!(max_level, 3);
        assert_eq!(
            levels.into_iter().collect::<Vec<_>>(),
            [(1, 1_000), (2, 5_000), (3, 120_000)]
        );
    }

    #[test]
    fn parse_delay_level_with_empty_string() {
        for input in ["", " \t  "] {
            assert_eq!(StringUtils::parse_delay_level(input).unwrap_err(), "Empty time unit");
        }
    }

    #[test]
    fn parse_delay_level_with_millisecond_overflow() {
        let result = StringUtils::parse_delay_level("9223372036854775807s");
        assert!(result.is_err());
    }

    #[test]
    fn parse_delay_level_with_max_valid_delay_time() {
        let result = StringUtils::parse_delay_level("9223372036854775s").unwrap();
        let (delay_level_table, max_delay_level) = result;
        assert_eq!(delay_level_table[&1], i64::MAX - (i64::MAX % 1000));
        assert_eq!(max_delay_level, 1);
    }
}
