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
// Modified for Koral from flink-connector-files util/Utils.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `org.apache.flink.connector.file.src.util`: positions, result iterators,
//! the object pool and helpers.

mod checkpointed_position;
mod pool;
mod record_and_position;
mod result_iterators;

pub use checkpointed_position::{CheckpointedPosition, NO_OFFSET};
pub use pool::{Pool, Recycler};
pub use record_and_position::{MutableRecordAndPosition, RecordAndPosition};
pub use result_iterators::{
    ArrayResultIterator, IteratorResultIterator, RecordMapperWrapperRecordIterator,
    SingletonResultIterator, wrap_reader,
};

use crate::reader::BulkFormatReader;
use std::io;
use std::panic::{self, AssertUnwindSafe};

/// Java's `java.io.Closeable`.
pub trait Closeable {
    /// Releases the resources held.
    fn close(&mut self) -> io::Result<()>;
}

/// `Utils.doWithCleanupOnException`: runs `code` and closes `to_clean_up` quietly when it
/// fails. A panic closes it too and then continues unwinding; Java wraps an unchecked
/// exception into an `IOException` instead.
pub fn do_with_cleanup_on_exception<R>(
    to_clean_up: &mut dyn Closeable,
    code: impl FnOnce() -> io::Result<R>,
) -> io::Result<R> {
    match panic::catch_unwind(AssertUnwindSafe(code)) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            let _ = to_clean_up.close();
            Err(error)
        }
        Err(payload) => {
            let _ = to_clean_up.close();
            panic::resume_unwind(payload)
        }
    }
}

/// `Utils.forEachRemaining`: applies `action` to every remaining record and closes the
/// reader, also when reading fails. A failure to close replaces the result, like Java's
/// `finally` block.
pub fn for_each_remaining<T>(
    reader: &mut dyn BulkFormatReader<T>,
    mut action: impl FnMut(T),
) -> io::Result<()> {
    let result = (|| {
        while let Some(mut batch) = reader.read_batch()? {
            while let Some(record) = batch.next() {
                action(record.into_record());
            }
            batch.release_batch();
        }
        Ok(())
    })();
    reader.close()?;
    result
}
