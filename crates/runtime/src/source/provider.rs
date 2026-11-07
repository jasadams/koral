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
// Modified for Koral from flink-runtime runtime/source/coordinator/
// SourceCoordinatorProvider.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink's `SourceCoordinatorProvider`.
//!
//! The provider creates the source coordinator's executors and context and
//! returns it wrapped in `RecreateOnResetOperatorCoordinator`, so a reset
//! replaces the coordinator instead of resetting it in place.
//!
//! Rust-forced differences:
//!
//! - Executors come from injected factories; the provider creates no threads.
//!   The coordinator thread name is passed to the factory, as Flink's thread
//!   factory names its thread.
//! - The closing executor and timer used by the recreate wrapper are injected
//!   with the provider's services; Flink creates a closing thread per reset.
//! - The source is shared as `Arc`; Flink shares the serializable source value.
//! - The class loader and MDC parts of the thread factory are not ported. The
//!   coordinator thread name keeps the job id but not the job name, which the
//!   Rust `Context` does not expose.

use crate::coordination::{
    self, Context, CoordinatorExecutorFactory, InnerCoordinatorProvider, JobId,
    OperatorCoordinator, RecreateOnResetOperatorCoordinator, ScheduledExecutorFactory, Timer,
};
use crate::executor_notifier::Executor;
use crate::jobgraph::OperatorId;
use crate::source::coordinator::{SourceCoordinator, SourceCoordinatorContext};
use crate::source::tracker::SplitAssignmentTracker;
use koral_connector_api::{Source, SourceError, SourceSplit};
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;
use std::time::Duration;

/// The injected executors and closing deadline used by a provider.
pub struct CoordinatorServices {
    pub coordinator_executor_factory: Arc<dyn CoordinatorExecutorFactory>,
    pub worker_executor_factory: Arc<dyn ScheduledExecutorFactory>,
    pub closing_executor: Arc<dyn Executor>,
    pub timer: Arc<dyn Timer>,
    pub closing_timeout: Duration,
}

struct ProviderInner<R, S: SourceSplit + PartialEq + Clone, C> {
    operator_name: String,
    operator_id: OperatorId,
    source: Arc<dyn Source<Record = R, Split = S, EnumCheckpoint = C>>,
    services: CoordinatorServices,
    #[cfg(test)]
    created_contexts: Mutex<Vec<std::sync::Weak<SourceCoordinatorContext<S>>>>,
}

/// Flink `SourceCoordinatorProvider`.
///
/// `R`, `S` and `C` name the source's record, split and enumerator-checkpoint
/// types, which Flink wildcards in `Source<?, SplitT, ?>`.
pub struct SourceCoordinatorProvider<R, S: SourceSplit + PartialEq + Clone, C> {
    inner: Arc<ProviderInner<R, S, C>>,
}

impl<R, S: SourceSplit + PartialEq + Clone, C> Clone for SourceCoordinatorProvider<R, S, C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<R, S, C> SourceCoordinatorProvider<R, S, C>
where
    S: SourceSplit + PartialEq + Clone + 'static,
    R: 'static,
    C: 'static,
{
    pub fn new(
        operator_name: impl Into<String>,
        operator_id: OperatorId,
        source: Arc<dyn Source<Record = R, Split = S, EnumCheckpoint = C>>,
        services: CoordinatorServices,
    ) -> Self {
        Self {
            inner: Arc::new(ProviderInner {
                operator_name: operator_name.into(),
                operator_id,
                source,
                services,
                #[cfg(test)]
                created_contexts: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Builds the concrete wrapper. Tests use its reset helpers directly.
    pub fn create_wrapper(&self, context: Arc<dyn Context>) -> RecreateOnResetOperatorCoordinator {
        let provider: Arc<dyn InnerCoordinatorProvider> = Arc::new(self.clone());
        RecreateOnResetOperatorCoordinator::new(
            context,
            provider,
            Arc::clone(&self.inner.services.closing_executor),
            Arc::clone(&self.inner.services.timer),
            self.inner.services.closing_timeout,
        )
    }

    /// Live contexts created so far, for tests. Weak records avoid extending
    /// the generation lifetime that the lifetime test measures.
    #[cfg(test)]
    pub(crate) fn created_contexts(&self) -> Vec<Arc<SourceCoordinatorContext<S>>> {
        self.inner
            .created_contexts
            .lock()
            .expect("the test context record lock is never poisoned here")
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect()
    }

    /// The number of contexts created, including released generations.
    #[cfg(test)]
    pub(crate) fn created_context_count(&self) -> usize {
        self.inner
            .created_contexts
            .lock()
            .expect("the test context record lock is never poisoned here")
            .len()
    }
}

impl<R, S, C> coordination::Provider for SourceCoordinatorProvider<R, S, C>
where
    S: SourceSplit + PartialEq + Clone + 'static,
    R: 'static,
    C: 'static,
{
    fn operator_id(&self) -> OperatorId {
        self.inner.operator_id
    }

    fn create(
        &self,
        context: Arc<dyn Context>,
    ) -> Result<Box<dyn OperatorCoordinator>, SourceError> {
        Ok(Box::new(self.create_wrapper(context)))
    }
}

/// Flink's `MdcUtils.MAX_JOB_NAME_IN_THREAD_NAME`.
const MAX_JOB_NAME_IN_THREAD_NAME: usize = 32;
const TRUNCATED_JOB_NAME_TAIL_LENGTH: usize = 9;
const TRUNCATION_MARKER: &str = "...";
const TRUNCATED_JOB_NAME_HEAD_LENGTH: usize =
    MAX_JOB_NAME_IN_THREAD_NAME - TRUNCATION_MARKER.len() - TRUNCATED_JOB_NAME_TAIL_LENGTH;

/// Java's `Character.isWhitespace`.
fn is_java_whitespace(character: char) -> bool {
    match character {
        '\u{0009}'..='\u{000D}' | '\u{001C}'..='\u{001F}' => true,
        '\u{0085}' | '\u{00A0}' | '\u{2007}' | '\u{202F}' => false,
        _ => character.is_whitespace(),
    }
}

/// Flink's `MdcUtils.jobThreadNameSuffix`: ` (job: <name> / <id>)`, or ` (job: <id>)`
/// for a missing or blank name. The name is stripped and, beyond 32 UTF-16 code
/// units, cut to its first 20, `...` and its last 9; the id is never truncated.
pub(crate) fn job_thread_name_suffix(job_id: JobId, job_name: Option<&str>) -> String {
    let name = job_name
        .map(|name| name.trim_matches(is_java_whitespace))
        .unwrap_or("");
    if name.is_empty() {
        return format!(" (job: {job_id})");
    }
    let units: Vec<u16> = name.encode_utf16().collect();
    let name = if units.len() <= MAX_JOB_NAME_IN_THREAD_NAME {
        name.to_owned()
    } else {
        // A cut inside a surrogate pair cannot be held in a Rust string and becomes
        // U+FFFD.
        format!(
            "{}{TRUNCATION_MARKER}{}",
            String::from_utf16_lossy(&units[..TRUNCATED_JOB_NAME_HEAD_LENGTH]),
            String::from_utf16_lossy(&units[units.len() - TRUNCATED_JOB_NAME_TAIL_LENGTH..])
        )
    };
    format!(" (job: {name} / {job_id})")
}

impl<R, S, C> InnerCoordinatorProvider for SourceCoordinatorProvider<R, S, C>
where
    S: SourceSplit + PartialEq + Clone + 'static,
    R: 'static,
    C: 'static,
{
    fn create_inner(
        &self,
        context: Arc<dyn Context>,
    ) -> Result<Box<dyn OperatorCoordinator>, SourceError> {
        // Flink appends the job name and id to disambiguate same-named operators.
        let coordinator_thread_name = format!(
            "SourceCoordinator-{}{}",
            self.inner.operator_name,
            job_thread_name_suffix(context.job_id(), context.job_name().as_deref())
        );
        let coordinator_executor = self
            .inner
            .services
            .coordinator_executor_factory
            .create_coordinator_executor(&coordinator_thread_name);
        let worker_executor = self
            .inner
            .services
            .worker_executor_factory
            .create_scheduled_executor(&format!("{coordinator_thread_name}-worker"));
        let split_serializer = self.inner.source.split_serializer();
        let context_impl = Arc::new(SourceCoordinatorContext::new(
            coordinator_executor,
            worker_executor,
            Arc::clone(&context),
            split_serializer,
            SplitAssignmentTracker::new(),
            context.is_concurrent_execution_attempts_supported(),
        ));
        #[cfg(test)]
        self.inner
            .created_contexts
            .lock()
            .expect("the test context record lock is never poisoned here")
            .push(Arc::downgrade(&context_impl));
        Ok(Box::new(SourceCoordinator::new(
            self.inner.operator_name.clone(),
            Arc::clone(&self.inner.source),
            context_impl,
        )))
    }
}

#[cfg(test)]
#[path = "provider_tests.rs"]
mod tests;
