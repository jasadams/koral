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
// Modified for Koral from reader/RecordsWithSplitIds.java at the module's pin.

use std::collections::HashSet;

/// The elements handed from a native fetcher to its reader. Split IDs are opaque
/// exact strings, including for empty and removed splits.
pub trait RecordsWithSplitIds<E>: Send {
    /// Advance to the first/next split, or None after the last split.
    fn next_split(&mut self) -> Option<&str>;

    /// Advance within the current split, or None after its last record.
    fn next_record_from_split(&mut self) -> Option<E>;

    /// Splits finished by this batch. This metadata does not depend on iteration.
    fn finished_splits(&self) -> &HashSet<String>;

    /// Called explicitly after all records in the batch have been processed.
    /// Dropping a batch does not imply that it was processed.
    fn recycle(&mut self) {}
}

/// An owned batch; the record type remains the connector's native type.
pub type Records<E> = Box<dyn RecordsWithSplitIds<E>>;
