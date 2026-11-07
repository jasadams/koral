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
// Modified for Koral from flink-table-common table/connector/sink/{DynamicTableSink,
// SinkV2Provider}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `DynamicTableSink` and `SinkV2Provider`.

use crate::changelog::ChangelogMode;
use koral_connector_api::Sink;
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Flink `DynamicTableSink.Context`. `createTypeInformation`,
/// `createDataStructureConverter` and the deprecated `getTargetColumns` are not ported.
pub trait DynamicTableSinkContext: Send + Sync {
    /// Flink `isBounded`.
    fn is_bounded(&self) -> bool;
}

/// Flink `DynamicTableSink`.
/// `Any` is a supertrait so a consumer can downcast to the concrete sink.
pub trait DynamicTableSink: Any + Send + Sync {
    /// Flink `getChangelogMode`.
    fn changelog_mode(&self, requested_mode: &ChangelogMode) -> ChangelogMode;

    /// Flink `getSinkRuntimeProvider`.
    fn sink_runtime_provider(
        &self,
        context: &dyn DynamicTableSinkContext,
    ) -> Box<dyn SinkRuntimeProvider>;

    /// Flink `copy`.
    fn copy(&self) -> Box<dyn DynamicTableSink>;

    /// Flink `asSummaryString`.
    fn as_summary_string(&self) -> String;
}

/// Flink `DynamicTableSink.SinkRuntimeProvider`.
pub trait SinkRuntimeProvider: Send + Sync {
    /// Java's `instanceof SinkV2Provider`.
    fn as_sink_v2_provider(&self) -> Option<&dyn SinkV2Provider> {
        None
    }
}

impl<T: SinkRuntimeProvider + ?Sized> SinkRuntimeProvider for Arc<T> {
    fn as_sink_v2_provider(&self) -> Option<&dyn SinkV2Provider> {
        (**self).as_sink_v2_provider()
    }
}

/// Flink `SinkV2Provider`, which wraps `Sink<RowData>`. Create one with
/// `<dyn SinkV2Provider>::of`.
pub trait SinkV2Provider: SinkRuntimeProvider {
    /// Flink `createSink`.
    fn create_sink(&self) -> Arc<dyn Sink>;

    /// Flink `getAdditionalMetricVariables`.
    fn additional_metric_variables(&self) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
}

struct WrappedSinkProvider {
    sink: Arc<dyn Sink>,
}

impl SinkRuntimeProvider for WrappedSinkProvider {
    fn as_sink_v2_provider(&self) -> Option<&dyn SinkV2Provider> {
        Some(self)
    }
}

impl SinkV2Provider for WrappedSinkProvider {
    fn create_sink(&self) -> Arc<dyn Sink> {
        Arc::clone(&self.sink)
    }
}

impl dyn SinkV2Provider {
    /// Flink `SinkV2Provider.of(sink)`. The overload with a sink parallelism belongs to
    /// `ParallelismProvider` and is not ported.
    pub fn of(sink: Arc<dyn Sink>) -> Arc<dyn SinkV2Provider> {
        Arc::new(WrappedSinkProvider { sink })
    }
}
