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
// Modified for Koral from the factory discovery of flink-table-common
// table/factories/FactoryUtil.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The explicit factory registry that replaces Java's `ServiceLoader` discovery and
//! class loader. Factories are registered by kind and kept in registration order.

use crate::factories::{
    DecodingFormatFactory, DynamicTableSinkFactory, DynamicTableSourceFactory,
    EncodingFormatFactory, Factory,
};
use std::any::Any;
use std::fmt;
use std::sync::Arc;

/// Which factory interface a registered factory implements.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FactoryKind {
    DynamicTableSource,
    DynamicTableSink,
    DecodingFormat,
    EncodingFormat,
}

struct Entry {
    kind: FactoryKind,
    type_name: &'static str,
    factory: Arc<dyn Factory>,
    /// The [`Registered`] value the factory was registered as, for typed retrieval.
    typed: Arc<dyn Any + Send + Sync>,
}

/// A factory found in the registry with the Rust type name it was registered under,
/// which stands in for the factory class name Flink prints when discovery fails. The
/// name comes from `std::any::type_name`, which is not a stable string: use it in
/// diagnostics only.
pub struct Registered<T: ?Sized> {
    type_name: &'static str,
    factory: Arc<T>,
}

impl<T: ?Sized> Registered<T> {
    /// The type name of the registered factory.
    pub fn type_name(&self) -> &'static str {
        self.type_name
    }

    /// The factory.
    pub fn factory(&self) -> &Arc<T> {
        &self.factory
    }
}

impl<T: ?Sized> Clone for Registered<T> {
    fn clone(&self) -> Self {
        Self {
            type_name: self.type_name,
            factory: Arc::clone(&self.factory),
        }
    }
}

/// A registered factory of any kind.
#[derive(Clone)]
pub struct FactoryEntry {
    kind: FactoryKind,
    type_name: &'static str,
    factory: Arc<dyn Factory>,
}

impl FactoryEntry {
    pub fn kind(&self) -> FactoryKind {
        self.kind
    }

    /// The type name of the registered factory.
    pub fn type_name(&self) -> &'static str {
        self.type_name
    }

    pub fn factory(&self) -> &Arc<dyn Factory> {
        &self.factory
    }

    /// Flink `factoryIdentifier`.
    pub fn identifier(&self) -> &str {
        self.factory.factory_identifier()
    }
}

/// A set of factories, passed on the factory context in place of the class loader.
/// Duplicates are kept: reporting two factories with one identifier is the job of the
/// discovery helper that reads the registry.
#[derive(Default)]
pub struct FactoryRegistry {
    entries: Vec<Entry>,
}

impl FactoryRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table source factory.
    pub fn register_source_factory<F: DynamicTableSourceFactory + 'static>(
        &mut self,
        factory: Arc<F>,
    ) {
        let dynamic: Arc<dyn DynamicTableSourceFactory> = factory.clone();
        self.push(
            FactoryKind::DynamicTableSource,
            std::any::type_name::<F>(),
            factory,
            dynamic,
        );
    }

    /// Registers a table sink factory.
    pub fn register_sink_factory<F: DynamicTableSinkFactory + 'static>(&mut self, factory: Arc<F>) {
        let dynamic: Arc<dyn DynamicTableSinkFactory> = factory.clone();
        self.push(
            FactoryKind::DynamicTableSink,
            std::any::type_name::<F>(),
            factory,
            dynamic,
        );
    }

    /// Registers a decoding format factory for runtime decoders of type `I`.
    pub fn register_decoding_format_factory<I: 'static, F: DecodingFormatFactory<I> + 'static>(
        &mut self,
        factory: Arc<F>,
    ) {
        let dynamic: Arc<dyn DecodingFormatFactory<I>> = factory.clone();
        self.push(
            FactoryKind::DecodingFormat,
            std::any::type_name::<F>(),
            factory,
            dynamic,
        );
    }

    /// Registers an encoding format factory for runtime encoders of type `I`.
    pub fn register_encoding_format_factory<I: 'static, F: EncodingFormatFactory<I> + 'static>(
        &mut self,
        factory: Arc<F>,
    ) {
        let dynamic: Arc<dyn EncodingFormatFactory<I>> = factory.clone();
        self.push(
            FactoryKind::EncodingFormat,
            std::any::type_name::<F>(),
            factory,
            dynamic,
        );
    }

    fn push<F: Factory + 'static, T: ?Sized + Send + Sync + 'static>(
        &mut self,
        kind: FactoryKind,
        type_name: &'static str,
        factory: Arc<F>,
        typed: Arc<T>,
    ) {
        self.entries.push(Entry {
            kind,
            type_name,
            factory,
            typed: Arc::new(Registered {
                type_name,
                factory: typed,
            }),
        });
    }

    /// The number of registered factories.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Every registered factory, in registration order.
    pub fn entries(&self) -> Vec<FactoryEntry> {
        self.entries
            .iter()
            .map(|entry| FactoryEntry {
                kind: entry.kind,
                type_name: entry.type_name,
                factory: Arc::clone(&entry.factory),
            })
            .collect()
    }

    fn typed<T: ?Sized + Send + Sync + 'static>(&self, kind: FactoryKind) -> Vec<Registered<T>> {
        self.entries
            .iter()
            .filter(|entry| entry.kind == kind)
            .filter_map(|entry| entry.typed.downcast_ref::<Registered<T>>().cloned())
            .collect()
    }

    /// The registered table source factories.
    pub fn source_factories(&self) -> Vec<Registered<dyn DynamicTableSourceFactory>> {
        self.typed(FactoryKind::DynamicTableSource)
    }

    /// The registered table sink factories.
    pub fn sink_factories(&self) -> Vec<Registered<dyn DynamicTableSinkFactory>> {
        self.typed(FactoryKind::DynamicTableSink)
    }

    /// The registered decoding format factories producing decoders of type `I`.
    pub fn decoding_format_factories<I: 'static>(
        &self,
    ) -> Vec<Registered<dyn DecodingFormatFactory<I>>> {
        self.typed(FactoryKind::DecodingFormat)
    }

    /// The registered encoding format factories producing encoders of type `I`.
    pub fn encoding_format_factories<I: 'static>(
        &self,
    ) -> Vec<Registered<dyn EncodingFormatFactory<I>>> {
        self.typed(FactoryKind::EncodingFormat)
    }
}

impl fmt::Debug for FactoryRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_list()
            .entries(
                self.entries
                    .iter()
                    .map(|entry| (entry.kind, entry.factory.factory_identifier().to_owned())),
            )
            .finish()
    }
}
