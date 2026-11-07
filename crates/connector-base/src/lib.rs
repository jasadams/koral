// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Modified for Koral: Rust ownership, async handover and injected Tokio execution.

//! Connector implementation support: bounded handover and native split fetchers.
//! This is not an engine runtime or a complete source reader. See the crate README
//! for the pinned Flink provenance, behavioral mapping and integration gaps.

pub mod handover;
pub mod source;

/// Reusable test collaborators for this crate's tests.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
