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
// Modified for Koral from flink-connector-kafka at v5.0.0
// (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The source side of Flink's `flink-connector-kafka`.
//!
//! See the crate README for the mapping of every Flink class, the ported tests and the
//! differences from Flink.
#![forbid(unsafe_code)]

pub mod admin;
mod client_config;
pub mod enumerator;
pub mod reader;
mod retry;
mod serde_utils;
pub mod sink;
pub mod source;
pub mod split;
pub mod table;
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
pub mod types;
