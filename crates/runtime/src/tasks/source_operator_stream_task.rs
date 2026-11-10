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
// streaming/runtime/tasks/SourceOperatorStreamTask.java,
// streaming/runtime/io/{StreamTaskSourceInput,StreamOneInputProcessor}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceOperatorStreamTask`: the task whose head is a [`SourceOperator`].
//!
//! Its input is the source operator (`StreamTaskSourceInput`): the default action calls
//! `emitNext`, which polls the reader and pushes what it reads through the chain. When the input
//! ends, the input processor ends the head's input (`StreamOneInputProcessor`), and the task emits
//! the maximum watermark before its operators finish.
//!
//! How the Java maps:
//!
//! - `SourceOperatorStreamTask` is a subclass; here it is [`StreamTask`] with [`SourceTaskKind`].
//! - The reader is created by whoever builds the source operator (the factory closure of the
//!   chain), not by `initReader`: the Koral operator takes its reader at construction.
//! - Deferred: externally induced sources (`ExternallyInducedSourceReader`), stop with
//!   savepoint, and the task of a source deployed finished (`StreamTaskFinishedOnRestoreSourceInput`).

use crate::availability::{AvailabilityFuture, AvailabilityProvider};
use crate::chain::RegularOperatorChain;
use crate::graph::StreamConfig;
use crate::operators::OperatorError;
use crate::source::operator::{DataInputStatus, SourceOperator};
use crate::source::output::{AsyncDataOutputToOutput, SharedDataOutput};
use crate::tasks::environment::Environment;
use crate::tasks::stream_task::{
    StreamInputProcessor, StreamTask, StreamTaskHandle, StreamTaskKind,
};
use crate::watermarkstatus::WatermarkStatus;
use koral_connector_api::eventtime::Watermark;
use koral_connector_api::source::SourceSplit;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

/// Flink's `SourceOperatorStreamTask<T>`: a stream task over a source operator.
pub type SourceOperatorStreamTask<T, S> = StreamTask<T, SourceOperator<T, S>>;

/// Flink's `new SourceOperatorStreamTask(env)`, over the config of its chain, whose head is the
/// source operator.
pub fn source_operator_stream_task<T, S>(
    environment: Environment,
    head: StreamConfig,
    availability: Option<Box<dyn AvailabilityProvider>>,
) -> (SourceOperatorStreamTask<T, S>, StreamTaskHandle)
where
    T: 'static,
    S: SourceSplit + Clone + 'static,
{
    StreamTask::new(
        environment,
        head,
        availability,
        Box::new(SourceTaskKind { output: None }),
    )
}

/// What `SourceOperatorStreamTask` supplies to a `StreamTask`.
pub struct SourceTaskKind<T> {
    output: Option<SharedDataOutput<T>>,
}

impl<T: 'static, S> StreamTaskKind<T, SourceOperator<T, S>> for SourceTaskKind<T>
where
    S: SourceSplit + Clone + 'static,
{
    /// Flink `init`: the input is the source operator, its output the chain's main output.
    fn init(
        &mut self,
        chain: &Rc<RegularOperatorChain<T, SourceOperator<T, S>>>,
    ) -> Result<Box<dyn StreamInputProcessor>, OperatorError> {
        let output: SharedDataOutput<T> = Rc::new(RefCell::new(AsyncDataOutputToOutput::new(
            Rc::clone(chain.main_operator_output()),
        )));
        self.output = Some(Rc::clone(&output));
        Ok(Box::new(SourceInputProcessor {
            chain: Rc::clone(chain),
            output,
            finished: false,
        }))
    }

    /// Flink `advanceToEndOfEventTime`: the source's output becomes active and its watermark the
    /// maximum, so that the operators downstream see event time end.
    fn advance_to_end_of_event_time(&mut self) -> Result<(), OperatorError> {
        let output = self
            .output
            .as_ref()
            .ok_or("the source task has no output: it was not initialized")?;
        let mut output = output.borrow_mut();
        output.emit_watermark_status(WatermarkStatus::Active)?;
        output.emit_watermark(Watermark::MAX_WATERMARK)?;
        Ok(())
    }
}

/// Flink's `StreamOneInputProcessor` over a `StreamTaskSourceInput`.
struct SourceInputProcessor<T: 'static, S: SourceSplit + Clone + 'static> {
    chain: Rc<RegularOperatorChain<T, SourceOperator<T, S>>>,
    output: SharedDataOutput<T>,
    finished: bool,
}

impl<T: 'static, S: SourceSplit + Clone + 'static> AvailabilityProvider
    for SourceInputProcessor<T, S>
{
    fn is_available(&mut self) -> bool {
        let mut future = self.get_available_future();
        Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop())) == Poll::Ready(())
    }

    fn get_available_future(&mut self) -> AvailabilityFuture {
        self.chain.main_operator().borrow_mut().is_available()
    }
}

impl<T: 'static, S: SourceSplit + Clone + 'static> StreamInputProcessor
    for SourceInputProcessor<T, S>
{
    /// Flink `processInput`: reads one element through the chain; at the end of the data the head
    /// ends its input.
    fn process_input(&mut self) -> Result<DataInputStatus, OperatorError> {
        if self.finished {
            return Ok(DataInputStatus::EndOfInput);
        }
        let status = self
            .chain
            .main_operator()
            .borrow_mut()
            .emit_next(Rc::clone(&self.output))?;
        if status == DataInputStatus::EndOfData {
            self.chain.end_input(1)?;
            self.finished = true;
        }
        Ok(status)
    }
}
