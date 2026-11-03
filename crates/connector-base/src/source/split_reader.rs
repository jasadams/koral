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
// Modified for Koral from SourceSplit.java and reader/splitreader/
// {SplitReader,SplitsChange,SplitsAddition,SplitsRemoval}.java at the module pin.

use super::Records;
use std::io;
use std::sync::Arc;

/// A connector-owned split descriptor, not an engine recovery DTO.
pub trait SourceSplit: Send + Sync + 'static {
    fn split_id(&self) -> &str;
}

/// Flink's split-change subclasses represented as a borrowed Rust enum.
/// Arc preserves descriptor sharing without requiring descriptors to be cloned.
pub enum SplitsChange<'a, S> {
    Addition(&'a [Arc<S>]),
    Removal(&'a [Arc<S>]),
}

impl<S> SplitsChange<'_, S> {
    pub fn splits(&self) -> &[Arc<S>] {
        match self {
            Self::Addition(splits) | Self::Removal(splits) => splits,
        }
    }
}

/// The native reader. The fetcher serializes fetch, changes, pause/resume and
/// close. Only wake_up is called concurrently, including during native fetch.
/// Implementations must not require a fetch-held lock to execute wake_up.
pub trait SplitReader<E, S: SourceSplit>: Send + Sync + 'static {
    /// A blocking, resumable fetch. Wakeup is nonterminal: return normally, with
    /// the next fetch resuming where this fetch stopped, rather than closing.
    fn fetch(&self) -> io::Result<Records<E>>;

    /// Nonblocking changes. Empty/invalid and removed splits must also be
    /// reported as finished in batches so reader-side resources can be cleaned up.
    fn handle_splits_changes(&self, changes: SplitsChange<'_, S>) -> io::Result<()>;

    fn wake_up(&self);

    /// Upstream's default is unsupported; only the explicit allow-unaligned
    /// setting permits the fetcher task to ignore this particular failure.
    fn pause_or_resume_splits(&self, _pause: &[Arc<S>], _resume: &[Arc<S>]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "split reader does not support pausing or resuming splits",
        ))
    }

    fn close(&self) -> io::Result<()>;
}
