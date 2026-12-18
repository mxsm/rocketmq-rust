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

use chrono::NaiveDate;

use super::*;

fn on(day: u32, hour: u32, minute: u32) -> NaiveDateTime {
    NaiveDate::from_ymd_opt(2026, 12, day)
        .unwrap()
        .and_hms_opt(hour, minute, 0)
        .unwrap()
}

#[test]
fn paths_keep_parent_at_signs_and_default_to_the_last_call() {
    for path in ["flight.rmqrec", "logs@east/flight.rmqrec", r"logs@east\flight.rmqrec"] {
        let at = At::parse(path).unwrap();
        assert_eq!(at.path, PathBuf::from(path));
        assert_eq!(at.time.resolve(100, 3456).unwrap(), 3456);
        let at = At::parse(&format!("{path}@-10m")).unwrap();
        assert_eq!(at.path, PathBuf::from(path));
        assert_eq!(at.time.resolve(100, 900_023).unwrap(), 300_023);
    }
    for invalid in ["", "@10:42", "flight@", "flight@secret-value", "a\0b"] {
        let error = At::parse(invalid).unwrap_err();
        assert!(matches!(error, Error::Usage(_)));
        assert!(!error.to_string().contains("secret-value"));
    }
}

#[test]
fn relative_offsets_use_whole_units_and_never_wrap() {
    for (value, seconds) in [("-1s", 1), ("-10m", 600), ("-2h", 7200)] {
        assert_eq!(
            Moment::parse(value).unwrap().resolve(0, 7_200_001).unwrap(),
            7_200_001 - seconds * 1000
        );
    }
    for invalid in [
        "-0s",
        "-1.5s",
        "-3d",
        "10m",
        "-1",
        "--1s",
        "-+1h",
        "-18446744073709551615h",
        "-秒",
    ] {
        assert!(Moment::parse(invalid).is_err(), "{invalid}");
    }
    assert!(Moment::parse("-1s").unwrap().resolve(i64::MIN, i64::MIN).is_err());
    assert!(Moment::parse("10:42").unwrap().resolve(0, i64::MAX).is_err());
    assert!(Moment::Latest.resolve(100, 99).is_err());
}

#[test]
fn absolute_times_require_a_zone_and_preserve_milliseconds() {
    let expected = on(14, 2, 42).and_utc().timestamp_millis() + 30_125;
    for value in [
        "2026-12-14T10:42:30.125+08:00",
        "2026-12-14T02:42:30.125Z",
        "2026-12-13T21:42:30.125-05:00",
        "2026-12-14 10:42:30.125 +08:00",
    ] {
        let at = At::parse(&format!("flight@{value}")).unwrap();
        assert_eq!(at.time.resolve(0, 1).unwrap(), expected);
    }
    for invalid in [
        "2026-12-14T02:42:30",
        "2026-12-14",
        "2026-12-14T10:42:30+25:00",
        "2026-02-29T13:00:00Z",
    ] {
        assert!(Moment::parse(invalid).is_err(), "{invalid}");
    }
}

#[test]
fn clock_syntax_is_exact_and_uses_the_host_offset() {
    for invalid in [
        "1:01", "10:1", "10:10:9", "24:00", "23:59:60", "01:60", " 1:00", "01:02Z", "時:分",
    ] {
        assert!(Moment::parse(invalid).is_err(), "{invalid}");
    }
    let local = Local
        .from_local_datetime(&on(14, 10, 42))
        .single()
        .unwrap()
        .timestamp_millis();
    for (value, delta) in [("10:42", 0), ("10:42:30", 30_000)] {
        let at = Moment::parse(value).unwrap();
        // A point just after the last sample is still eligible for the replay freshness check.
        assert_eq!(at.resolve(local - 1_000, local + 28_000).unwrap(), local + delta);
    }
}

#[test]
fn crossing_midnight_requires_a_date_only_for_repeated_wall_times() {
    let clock = on(14, 10, 42).time();
    let resolve = |first, last| {
        wall_time(first, last, clock, |dt| {
            MappedLocalTime::Single(dt.and_utc().timestamp_millis())
        })
    };
    let expected = on(14, 10, 42).and_utc().timestamp_millis();
    assert_eq!(resolve(on(14, 9, 0), on(15, 10, 41)).unwrap(), expected);
    assert_eq!(resolve(on(13, 23, 0), on(14, 11, 0)).unwrap(), expected);
    assert_eq!(resolve(on(13, 23, 0), on(15, 1, 0)).unwrap(), expected);
    for (first, last) in [(on(14, 10, 42), on(15, 10, 42)), (on(13, 23, 0), on(16, 0, 0))] {
        assert!(matches!(resolve(first, last), Err(Error::Usage(_))));
    }
}

#[test]
fn both_a_dst_gap_and_a_fold_require_an_explicit_offset() {
    let first = on(14, 0, 0);
    let last = on(14, 4, 0);
    for mapped in [MappedLocalTime::None, MappedLocalTime::Ambiguous(0, 3_600_000)] {
        let result = wall_time(first, last, on(14, 2, 30).time(), |_| mapped);
        assert!(matches!(result, Err(Error::Usage(_))));
    }
}
