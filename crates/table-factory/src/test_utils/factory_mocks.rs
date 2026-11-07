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
//! Flink `FactoryMocks`: helpers that create a table source, sink or factory context
//! from a schema and options, and a registry that contains every test factory.

use crate::catalog::{DataType, ResolvedCatalogTable};
use crate::connector::sink::DynamicTableSink;
use crate::connector::source::DynamicTableSource;
use crate::error::ValidationException;
use crate::factory_util::{
    DefaultDynamicTableContext, create_dynamic_table_sink, create_dynamic_table_source,
};
use crate::identifier::ObjectIdentifier;
use crate::registry::FactoryRegistry;
use crate::test_utils::other_factories::{
    TestConflictingDynamicTableFactory1, TestConflictingDynamicTableFactory2,
    TestDynamicTableSinkFactory, TestDynamicTableSinkOnlyFactory, TestDynamicTableSourceFactory,
    TestDynamicTableSourceOnlyFactory,
};
use crate::test_utils::test_dynamic_table_factory::TestDynamicTableFactory;
use crate::test_utils::test_format_factory::{TestDecoder, TestEncoder, TestFormatFactory};
use koral_connector_api::config::{Configuration, ReadableConfig};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Flink `FactoryMocks.IDENTIFIER`.
pub fn identifier() -> ObjectIdentifier {
    ObjectIdentifier::of("default", "default", "t1")
}

/// A registry with the factories Flink registers for its tests, in the same order: the
/// `test-connector` source and sink factory, the test format, the `test` source and
/// sink factories, the source-only and sink-only factories and two factories that
/// share the identifier `conflicting`.
pub fn registry() -> Arc<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    let connector = Arc::new(TestDynamicTableFactory::new());
    registry.register_source_factory(connector.clone());
    registry.register_sink_factory(connector);
    let format = Arc::new(TestFormatFactory);
    registry.register_decoding_format_factory::<TestDecoder, _>(format.clone());
    registry.register_encoding_format_factory::<TestEncoder, _>(format);
    registry.register_source_factory(Arc::new(TestDynamicTableSourceFactory::default()));
    registry.register_sink_factory(Arc::new(TestDynamicTableSinkFactory::default()));
    registry.register_sink_factory(Arc::new(TestDynamicTableSinkOnlyFactory));
    registry.register_source_factory(Arc::new(TestDynamicTableSourceOnlyFactory));
    let first = Arc::new(TestConflictingDynamicTableFactory1);
    registry.register_source_factory(first.clone());
    registry.register_sink_factory(first);
    let second = Arc::new(TestConflictingDynamicTableFactory2);
    registry.register_source_factory(second.clone());
    registry.register_sink_factory(second);
    Arc::new(registry)
}

fn table(schema: &DataType, options: BTreeMap<String, String>) -> ResolvedCatalogTable {
    ResolvedCatalogTable::new(schema.clone(), options)
}

/// Flink `createTableSource(schema, options)`.
pub fn create_table_source(
    schema: &DataType,
    options: BTreeMap<String, String>,
) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
    create_table_source_with_config(schema, options, Arc::new(Configuration::new()))
}

/// Flink `createTableSource(schema, options, readableConfig)`.
pub fn create_table_source_with_config(
    schema: &DataType,
    options: BTreeMap<String, String>,
    configuration: Arc<dyn ReadableConfig + Send + Sync>,
) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
    create_dynamic_table_source(
        None,
        identifier(),
        table(schema, options),
        configuration,
        registry(),
        false,
    )
}

/// Flink `createTableSink(schema, options)`.
pub fn create_table_sink(
    schema: &DataType,
    options: BTreeMap<String, String>,
) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
    create_table_sink_with_partition_keys(schema, Vec::new(), options)
}

/// Flink `createTableSink(schema, partitionKeys, options)`.
pub fn create_table_sink_with_partition_keys(
    schema: &DataType,
    partition_keys: Vec<String>,
    options: BTreeMap<String, String>,
) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
    create_dynamic_table_sink(
        None,
        identifier(),
        table(schema, options).with_partition_keys(partition_keys),
        Arc::new(Configuration::new()),
        registry(),
        false,
    )
}

/// Flink `createTableContext(schema, options)`.
pub fn create_table_context(
    schema: &DataType,
    options: BTreeMap<String, String>,
) -> DefaultDynamicTableContext {
    DefaultDynamicTableContext::new(
        identifier(),
        table(schema, options),
        Arc::new(Configuration::new()),
        registry(),
        false,
    )
}
