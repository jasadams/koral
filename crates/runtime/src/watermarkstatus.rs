// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral from flink-runtime
// streaming/runtime/watermarkstatus/WatermarkStatus.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `WatermarkStatus`: whether a source output is temporarily idle.

/// The status of a stream element source with respect to watermarks.
///
/// Flink exposes a status constructor that rejects every value other than
/// `-1` and `0`; Rust's enum carries only the two valid states.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WatermarkStatus {
    /// The source will not emit watermarks for an indefinite amount of time.
    Idle,
    /// The source may emit watermarks.
    Active,
}

impl WatermarkStatus {
    /// Flink's `IDLE_STATUS` wire value.
    pub const IDLE_STATUS: i32 = -1;

    /// Flink's `ACTIVE_STATUS` wire value.
    pub const ACTIVE_STATUS: i32 = 0;

    /// Flink's `IDLE` constant.
    pub const IDLE: Self = Self::Idle;

    /// Flink's `ACTIVE` constant.
    pub const ACTIVE: Self = Self::Active;

    /// Whether this status is idle.
    pub fn is_idle(self) -> bool {
        matches!(self, Self::Idle)
    }

    /// Whether this status is active.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Active)
    }

    /// The status as Flink's integer wire value.
    pub fn status(self) -> i32 {
        match self {
            Self::Idle => Self::IDLE_STATUS,
            Self::Active => Self::ACTIVE_STATUS,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::WatermarkStatus;

    #[test]
    fn statuses_match_the_upstream_wire_values() {
        assert_eq!(WatermarkStatus::IDLE.status(), -1);
        assert_eq!(WatermarkStatus::ACTIVE.status(), 0);
    }

    #[test]
    fn idle_and_active_are_mutually_exclusive() {
        assert!(WatermarkStatus::IDLE.is_idle());
        assert!(!WatermarkStatus::IDLE.is_active());
        assert!(WatermarkStatus::ACTIVE.is_active());
        assert!(!WatermarkStatus::ACTIVE.is_idle());
    }
}
