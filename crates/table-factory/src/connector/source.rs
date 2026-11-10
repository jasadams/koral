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
// Modified for Koral from flink-table-common table/connector/source/{DynamicTableSource,
// ScanTableSource,SourceProvider}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `DynamicTableSource`, `ScanTableSource` and `SourceProvider`.

use crate::changelog::ChangelogMode;
use koral_connector_api::erased_source::{ErasedEnumCheckpoint, ErasedSourceAdapter, ErasedSplit};
use koral_connector_api::source::{Boundedness, Source, SourceSplit};
use koral_types::Change;
use std::any::Any;
use std::sync::Arc;

/// Flink `DynamicTableSource.Context`. `createTypeInformation` and
/// `createDataStructureConverter` need Flink's runtime types and are not ported.
pub trait DynamicTableSourceContext: Send + Sync {}

/// Flink `ScanTableSource.ScanContext`.
pub trait ScanContext: DynamicTableSourceContext {}

/// Flink `DynamicTableSource`.
/// `Any` is a supertrait so a consumer can downcast to the concrete source, as Java
/// casts do.
pub trait DynamicTableSource: Any + Send + Sync {
    /// Flink `copy`.
    fn copy(&self) -> Box<dyn DynamicTableSource>;

    /// Flink `asSummaryString`.
    fn as_summary_string(&self) -> String;

    /// Java's `instanceof ScanTableSource`: the scan view of this source, if it has one.
    fn as_scan_table_source(&self) -> Option<&dyn ScanTableSource> {
        None
    }
}

/// Flink `ScanTableSource`.
pub trait ScanTableSource: DynamicTableSource {
    /// Flink `getChangelogMode`.
    fn changelog_mode(&self) -> ChangelogMode;

    /// Flink `getScanRuntimeProvider`.
    fn scan_runtime_provider(&self, context: &dyn ScanContext) -> Box<dyn ScanRuntimeProvider>;
}

/// Flink `ScanTableSource.ScanRuntimeProvider`.
pub trait ScanRuntimeProvider: Send + Sync {
    /// Flink `isBounded`.
    fn is_bounded(&self) -> bool;

    /// Java's `instanceof SourceProvider`.
    fn as_source_provider(&self) -> Option<&dyn SourceProvider> {
        None
    }
}

impl<T: ScanRuntimeProvider + ?Sized> ScanRuntimeProvider for Arc<T> {
    fn is_bounded(&self) -> bool {
        (**self).is_bounded()
    }

    fn as_source_provider(&self) -> Option<&dyn SourceProvider> {
        (**self).as_source_provider()
    }
}

/// An object-safe view of a [`Source`] of changes. The split and enumerator
/// checkpoint types are erased, so a consumer cannot drive the source through this
/// view: it reads the boundedness and recovers the concrete source with
/// [`ErasedSource::as_any`], which is how the composition root that built the source
/// uses it. A generic runtime would need the source's own types.
pub trait ErasedSource: Send + Sync {
    /// Flink `getBoundedness`.
    fn boundedness(&self) -> Boundedness;

    /// The concrete source, for downcasting.
    fn as_any(&self) -> &dyn Any;

    /// The source driven without naming its types: a source of [`ErasedSplit`]s and
    /// [`ErasedEnumCheckpoint`]s that converts to the connector's own at the boundary. This is
    /// what a job graph's source operator factory and the source coordinator use, so the
    /// runtime needs no per-connector registration.
    fn erased(
        self: Arc<Self>,
    ) -> Arc<dyn Source<Record = Change, Split = ErasedSplit, EnumCheckpoint = ErasedEnumCheckpoint>>;

    /// The shared handle as `Arc<dyn Any>`, for [`<dyn ErasedSource>::downcast`]. Callers use
    /// that function.
    #[doc(hidden)]
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

impl<S> ErasedSource for S
where
    S: Source<Record = Change> + 'static,
    S::Split: SourceSplit + Clone + PartialEq,
    S::EnumCheckpoint: Send + Sync + 'static,
{
    fn boundedness(&self) -> Boundedness {
        Source::boundedness(self)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }

    fn erased(
        self: Arc<Self>,
    ) -> Arc<dyn Source<Record = Change, Split = ErasedSplit, EnumCheckpoint = ErasedEnumCheckpoint>>
    {
        Arc::new(ErasedSourceAdapter::new(self))
    }
}

impl dyn ErasedSource {
    /// The typed accessor: the provider's shared source as `Arc<S>`, so a runtime that
    /// drives the source with its own split and enumerator checkpoint types holds the same
    /// allocation the provider holds. `None` when the source is not an `S`; the argument is
    /// consumed either way, so callers keep their own handle by passing a clone.
    pub fn downcast<S: Any + Send + Sync>(source: Arc<dyn ErasedSource>) -> Option<Arc<S>> {
        source.into_any_arc().downcast::<S>().ok()
    }
}

/// Flink `SourceProvider`, which wraps `Source<RowData, ?, ?>`. Rows are
/// [`Change`]s here. Create one with `<dyn SourceProvider>::of`.
pub trait SourceProvider: ScanRuntimeProvider {
    /// Flink `createSource`.
    fn create_source(&self) -> Arc<dyn ErasedSource>;
}

struct WrappedSourceProvider {
    source: Arc<dyn ErasedSource>,
}

impl ScanRuntimeProvider for WrappedSourceProvider {
    fn is_bounded(&self) -> bool {
        self.source.boundedness() == Boundedness::Bounded
    }

    fn as_source_provider(&self) -> Option<&dyn SourceProvider> {
        Some(self)
    }
}

impl SourceProvider for WrappedSourceProvider {
    fn create_source(&self) -> Arc<dyn ErasedSource> {
        Arc::clone(&self.source)
    }
}

impl<'a> dyn SourceProvider + 'a {
    /// The provider's source as its concrete type; see [`<dyn ErasedSource>::downcast`].
    /// It is callable on the borrowed view `ScanRuntimeProvider::as_source_provider` returns.
    pub fn typed_source<S: Any + Send + Sync>(&self) -> Option<Arc<S>> {
        <dyn ErasedSource>::downcast::<S>(self.create_source())
    }
}

impl dyn SourceProvider {
    /// Flink `SourceProvider.of(source)`. The overload with a source parallelism
    /// belongs to `ParallelismProvider` and is not ported.
    pub fn of<S>(source: S) -> Arc<dyn SourceProvider>
    where
        S: Source<Record = Change> + 'static,
        S::Split: SourceSplit + Clone + PartialEq,
        S::EnumCheckpoint: Send + Sync + 'static,
    {
        Arc::new(WrappedSourceProvider {
            source: Arc::new(source),
        })
    }
}
