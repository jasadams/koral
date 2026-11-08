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
// Modified for Koral from flink-connector-files file/sink/writer/FileWriter.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `FileWriter`: the sink writer that keeps one [`FileWriterBucket`] per bucket id.

use super::{FileWriterBucket, FileWriterBucketFactory, FileWriterBucketState};
use crate::sink::FileSinkCommittable;
use crate::sink::filesystem::{
    BucketAssigner, BucketAssignerContext, BucketWriter, OutputFileConfig, RollingPolicy,
};
use koral_connector_api::fs::Path;
use koral_connector_api::processing_time::{ProcessingTimeCallback, ProcessingTimeService};
use koral_connector_api::sink::SinkWriterContext;
use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::rc::{Rc, Weak};
use std::sync::Arc;

/// Flink `FileWriter.BucketerContext`.
struct BucketerContext {
    element_timestamp: Option<i64>,
    current_watermark: i64,
    current_processing_time: i64,
}

impl BucketAssignerContext for BucketerContext {
    fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    fn timestamp(&self) -> Option<i64> {
        self.element_timestamp
    }
}

struct Inner<IN> {
    base_path: Path,
    bucket_factory: Arc<dyn FileWriterBucketFactory<IN>>,
    bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
    bucket_writer: Arc<dyn BucketWriter<IN, String>>,
    rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
    processing_time_service: Rc<dyn ProcessingTimeService>,
    bucket_check_interval: i64,
    bucketer_context: BucketerContext,
    active_buckets: HashMap<String, FileWriterBucket<IN>>,
    output_file_config: OutputFileConfig,
    end_of_input: bool,
}

/// Flink `FileWriter<IN>`.
///
/// The writer registers itself with the processing time service to inspect its buckets, as
/// Flink's `FileWriter` is its own `ProcessingTimeCallback`. The timer holds the writer weakly,
/// so a dropped writer is not kept alive, and a timer that fires after the drop does nothing.
/// Java's `IOException` out of the callback fails the task; here the callback panics.
pub struct FileWriter<IN> {
    inner: Rc<RefCell<Inner<IN>>>,
}

struct BucketInspection<IN> {
    writer: Weak<RefCell<Inner<IN>>>,
}

impl<IN: 'static> ProcessingTimeCallback for BucketInspection<IN> {
    fn on_processing_time(&mut self, time: i64) {
        if let Some(writer) = self.writer.upgrade()
            && let Err(error) = Inner::on_processing_time(&writer, time)
        {
            panic!("Bucket inspection failed at {time}: {error}");
        }
    }
}

impl<IN: 'static> Inner<IN> {
    fn on_processing_time(this: &Rc<RefCell<Self>>, time: i64) -> io::Result<()> {
        {
            let mut inner = this.borrow_mut();
            for bucket in inner.active_buckets.values_mut() {
                bucket.on_processing_time(time)?;
            }
        }
        Self::register_next_bucket_inspection_timer(this);
        Ok(())
    }

    fn register_next_bucket_inspection_timer(this: &Rc<RefCell<Self>>) {
        let (service, next_inspection_time) = {
            let inner = this.borrow();
            (
                Rc::clone(&inner.processing_time_service),
                inner
                    .processing_time_service
                    .get_current_processing_time()
                    .wrapping_add(inner.bucket_check_interval),
            )
        };
        service.register_timer(
            next_inspection_time,
            Box::new(BucketInspection {
                writer: Rc::downgrade(this),
            }),
        );
    }
}

impl<IN: 'static> FileWriter<IN> {
    /// The constructor. Panics where Java's `checkArgument` throws.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        base_path: Path,
        bucket_assigner: Arc<dyn BucketAssigner<IN, String>>,
        bucket_factory: Arc<dyn FileWriterBucketFactory<IN>>,
        bucket_writer: Arc<dyn BucketWriter<IN, String>>,
        rolling_policy: Arc<dyn RollingPolicy<IN, String>>,
        output_file_config: OutputFileConfig,
        processing_time_service: Rc<dyn ProcessingTimeService>,
        bucket_check_interval: i64,
    ) -> Self {
        assert!(
            bucket_check_interval > 0,
            "Bucket checking interval for processing time should be positive."
        );
        Self {
            inner: Rc::new(RefCell::new(Inner {
                base_path,
                bucket_factory,
                bucket_assigner,
                bucket_writer,
                rolling_policy,
                processing_time_service,
                bucket_check_interval,
                bucketer_context: BucketerContext {
                    element_timestamp: None,
                    current_watermark: i64::MIN,
                    current_processing_time: i64::MIN,
                },
                active_buckets: HashMap::new(),
                output_file_config,
                end_of_input: false,
            })),
        }
    }

    /// `initializeState`.
    pub fn initialize_state(&mut self, bucket_states: &[FileWriterBucketState]) -> io::Result<()> {
        {
            let mut inner = self.inner.borrow_mut();
            for state in bucket_states {
                let bucket_id = state.get_bucket_id().to_owned();
                let restored_bucket = inner.bucket_factory.restore_bucket(
                    Arc::clone(&inner.bucket_writer),
                    Arc::clone(&inner.rolling_policy),
                    state,
                    &inner.output_file_config,
                )?;
                // `updateActiveBucketId`
                match inner.active_buckets.get_mut(&bucket_id) {
                    Some(bucket) => bucket.merge(restored_bucket)?,
                    None => {
                        inner.active_buckets.insert(bucket_id, restored_bucket);
                    }
                }
            }
        }
        Inner::register_next_bucket_inspection_timer(&self.inner);
        Ok(())
    }

    /// `write`.
    pub fn write(&mut self, element: &IN, context: &dyn SinkWriterContext) -> io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        let current_processing_time = inner.processing_time_service.get_current_processing_time();
        inner.bucketer_context = BucketerContext {
            element_timestamp: context.timestamp(),
            current_watermark: context.current_watermark(),
            current_processing_time,
        };
        let bucket_id = inner
            .bucket_assigner
            .get_bucket_id(element, &inner.bucketer_context);
        inner.get_or_create_bucket_for_bucket_id(&bucket_id)?;
        let now = inner.processing_time_service.get_current_processing_time();
        inner
            .active_buckets
            .get_mut(&bucket_id)
            .expect("the bucket was just created")
            .write(element, now)
    }

    /// `flush`.
    pub fn flush(&mut self, end_of_input: bool) -> io::Result<()> {
        self.inner.borrow_mut().end_of_input = end_of_input;
        Ok(())
    }

    /// `prepareCommit`.
    pub fn prepare_commit(&mut self) -> io::Result<Vec<FileSinkCommittable>> {
        let mut inner = self.inner.borrow_mut();
        let end_of_input = inner.end_of_input;
        let mut committables = Vec::new();
        let mut inactive = Vec::new();
        for (bucket_id, bucket) in inner.active_buckets.iter_mut() {
            if !bucket.is_active() {
                inactive.push(bucket_id.clone());
            } else {
                committables.extend(bucket.prepare_commit(end_of_input)?);
            }
        }
        for bucket_id in inactive {
            inner.active_buckets.remove(&bucket_id);
        }
        Ok(committables)
    }

    /// `snapshotState`.
    pub fn snapshot_state(
        &mut self,
        _checkpoint_id: i64,
    ) -> io::Result<Vec<FileWriterBucketState>> {
        let mut inner = self.inner.borrow_mut();
        let mut state = Vec::new();
        for bucket in inner.active_buckets.values_mut() {
            state.push(bucket.snapshot_state()?);
        }
        Ok(state)
    }

    /// `close`.
    pub fn close(&mut self) {
        for bucket in self.inner.borrow_mut().active_buckets.values_mut() {
            bucket.dispose_part_file();
        }
    }

    /// `onProcessingTime`.
    pub fn on_processing_time(&mut self, time: i64) -> io::Result<()> {
        Inner::on_processing_time(&self.inner, time)
    }

    /// `getActiveBuckets`: runs `inspect` over the buckets by id.
    pub fn with_active_buckets<R>(
        &self,
        inspect: impl FnOnce(&HashMap<String, FileWriterBucket<IN>>) -> R,
    ) -> R {
        inspect(&self.inner.borrow().active_buckets)
    }
}

impl<IN: 'static> Inner<IN> {
    fn get_or_create_bucket_for_bucket_id(&mut self, bucket_id: &str) -> io::Result<()> {
        if !self.active_buckets.contains_key(bucket_id) {
            let bucket_path = self.assemble_bucket_path(bucket_id)?;
            let bucket = self.bucket_factory.get_new_bucket(
                bucket_id,
                &bucket_path,
                Arc::clone(&self.bucket_writer),
                Arc::clone(&self.rolling_policy),
                &self.output_file_config,
            )?;
            self.active_buckets.insert(bucket_id.to_owned(), bucket);
        }
        Ok(())
    }

    fn assemble_bucket_path(&self, bucket_id: &str) -> io::Result<Path> {
        if bucket_id.is_empty() {
            return Ok(self.base_path.clone());
        }
        Ok(Path::with_child(&self.base_path, bucket_id)?)
    }
}
