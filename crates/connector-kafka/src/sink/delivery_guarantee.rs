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
// Modified for Koral from flink-connector-base DeliveryGuarantee.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! `DeliveryGuarantee`: what a sink promises about the records it writes.

/// Flink's `DeliveryGuarantee`, in the declaration order of the Java enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DeliveryGuarantee {
    /// Records are written in transactions that are committed when a checkpoint completes.
    ExactlyOnce,
    /// The sink waits at a checkpoint for every outstanding record to be acknowledged.
    AtLeastOnce,
    /// No guarantee: records may be lost, and duplicated after a failure.
    None,
}

impl DeliveryGuarantee {
    /// The enum constant's `name()`.
    pub fn name(self) -> &'static str {
        match self {
            Self::ExactlyOnce => "EXACTLY_ONCE",
            Self::AtLeastOnce => "AT_LEAST_ONCE",
            Self::None => "NONE",
        }
    }
}
