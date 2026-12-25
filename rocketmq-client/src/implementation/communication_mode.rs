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

/// Enum representing the different modes of communication.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum CommunicationMode {
    /// Synchronous communication mode.
    #[default]
    Sync,
    /// Asynchronous communication mode.
    Async,
    /// One-way communication mode.
    Oneway,
}

impl CommunicationMode {
    #[inline]
    pub const fn as_str(self) -> &'static str {
        match self {
            CommunicationMode::Sync => "SYNC",
            CommunicationMode::Async => "ASYNC",
            CommunicationMode::Oneway => "ONEWAY",
        }
    }
}

impl std::fmt::Display for CommunicationMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_and_type_properties() {
        fn assert_traits<T: Copy + Send + Sync>() {}
        assert_traits::<CommunicationMode>();
        assert_eq!(CommunicationMode::default(), CommunicationMode::Sync);
        assert_eq!(std::mem::size_of::<CommunicationMode>(), 1);
    }

    #[test]
    fn modes_have_distinct_values_and_consistent_names() {
        let modes = [
            (CommunicationMode::Sync, "Sync", "SYNC"),
            (CommunicationMode::Async, "Async", "ASYNC"),
            (CommunicationMode::Oneway, "Oneway", "ONEWAY"),
        ];

        for (i, &(mode, debug, name)) in modes.iter().enumerate() {
            assert_eq!(format!("{mode:?}"), debug);
            assert_eq!(mode.as_str(), name);
            assert_eq!(mode.to_string(), name);
            for (j, &(other, _, _)) in modes.iter().enumerate() {
                assert_eq!(mode == other, i == j, "{mode:?} vs {other:?}");
            }
        }
    }
}
