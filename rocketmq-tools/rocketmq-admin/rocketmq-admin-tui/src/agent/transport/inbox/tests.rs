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

use super::*;

#[test]
fn a_peer_gets_one_burst_and_then_only_earned_credit() {
    let start = Instant::now();
    let mut budget = Budget::new(start);
    let interval = Budget::cost();
    for _ in 0..REQUEST_BURST {
        budget.charge(start).unwrap();
    }
    let retry = budget.charge(start).unwrap_err();
    assert_eq!(retry.code, ErrorCode::RateLimited);
    assert_eq!(retry.retry_after_ms, Some(200));
    assert_eq!(
        budget
            .charge(start + interval - Duration::from_nanos(1))
            .unwrap_err()
            .retry_after_ms,
        Some(1)
    );
    budget.charge(start + interval).unwrap();
    assert!(budget.charge(start + interval).is_err());

    let idle = start + Duration::from_secs(30);
    for _ in 0..REQUEST_BURST {
        budget.charge(idle).unwrap();
    }
    assert!(budget.charge(idle).is_err());
}
