//! Reader outputs that record what the reader emits.
#![allow(dead_code)]

use koral_connector_api::eventtime::{Watermark, WatermarkOutput};
use koral_connector_api::source::{ReaderOutput, SourceOutput};
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

/// `TestingReaderOutput`: every emitted record with its timestamp, shared with the per-split
/// outputs it hands out.
/// The emitted records with the timestamps they were emitted with.
pub type Emitted<T> = Rc<RefCell<Vec<(T, Option<i64>)>>>;

pub struct RecordingOutput<T> {
    pub records: Emitted<T>,
}

impl<T> RecordingOutput<T> {
    pub fn new() -> Self {
        Self {
            records: Rc::new(RefCell::new(Vec::new())),
        }
    }

    pub fn len(&self) -> usize {
        self.records.borrow().len()
    }
}

impl<T: Clone> RecordingOutput<T> {
    pub fn values(&self) -> Vec<T> {
        self.records
            .borrow()
            .iter()
            .map(|(v, _)| v.clone())
            .collect()
    }
}

impl<T> WatermarkOutput for RecordingOutput<T> {
    fn emit_watermark(&mut self, _watermark: Watermark) {}
    fn mark_idle(&mut self) {}
    fn mark_active(&mut self) {}
}

impl<T> SourceOutput<T> for RecordingOutput<T> {
    fn collect(&mut self, record: T) -> io::Result<()> {
        self.records.borrow_mut().push((record, None));
        Ok(())
    }

    fn collect_with_timestamp(&mut self, record: T, timestamp: i64) -> io::Result<()> {
        self.records.borrow_mut().push((record, Some(timestamp)));
        Ok(())
    }
}

impl<T: 'static> ReaderOutput<T> for RecordingOutput<T> {
    fn create_output_for_split(&mut self, _split_id: &str) -> Box<dyn SourceOutput<T>> {
        Box::new(RecordingOutput {
            records: Rc::clone(&self.records),
        })
    }

    fn release_output_for_split(&mut self, _split_id: &str) {}
}
