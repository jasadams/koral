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
// Modified for Koral from flink-connector-files impl/FileSourceRecordEmitter.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

use crate::split::{AsFileSourceSplit, FileSourceSplitState};
use crate::util::RecordAndPosition;
use koral_connector_base::source::{RecordEmitter, SourceOutput, SplitStateHandle};
use std::io;
use std::marker::PhantomData;

/// Flink `FileSourceRecordEmitter`: emits the record and moves the split state to the
/// position after it.
pub(crate) struct FileSourceRecordEmitter<T, SplitT> {
    marker: PhantomData<fn() -> (T, SplitT)>,
}

impl<T, SplitT> FileSourceRecordEmitter<T, SplitT> {
    pub(crate) fn new() -> Self {
        Self {
            marker: PhantomData,
        }
    }
}

impl<T, SplitT: AsFileSourceSplit>
    RecordEmitter<RecordAndPosition<T>, T, FileSourceSplitState<SplitT>>
    for FileSourceRecordEmitter<T, SplitT>
{
    fn emit_record(
        &mut self,
        element: RecordAndPosition<T>,
        output: &mut dyn SourceOutput<T>,
        split_state: SplitStateHandle<FileSourceSplitState<SplitT>>,
    ) -> io::Result<()> {
        let offset = element.get_offset();
        let record_skip_count = element.get_record_skip_count();
        output.collect(element.into_record())?;
        split_state
            .borrow_mut()
            .set_position(offset, record_skip_count);
        Ok(())
    }
}
