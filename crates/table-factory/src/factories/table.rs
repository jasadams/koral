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
// Modified for Koral from flink-table-common table/factories/{DynamicTableFactory,
// DynamicTableSourceFactory,DynamicTableSinkFactory}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `DynamicTableFactory` and its source and sink factories.

use crate::catalog::{DataType, ResolvedCatalogTable};
use crate::connector::sink::DynamicTableSink;
use crate::connector::source::DynamicTableSource;
use crate::error::ValidationException;
use crate::factories::Factory;
use crate::identifier::ObjectIdentifier;
use crate::options::OptionRef;
use crate::registry::FactoryRegistry;
use koral_connector_api::config::ReadableConfig;

/// Flink `DynamicTableFactory.Context`. The class loader is replaced by the factory
/// registry; `getEnrichmentOptions` is not ported.
pub trait DynamicTableFactoryContext: Send + Sync {
    /// Flink `getObjectIdentifier`.
    fn object_identifier(&self) -> &ObjectIdentifier;

    /// Flink `getCatalogTable`.
    fn catalog_table(&self) -> &ResolvedCatalogTable;

    /// Flink `getConfiguration`.
    fn configuration(&self) -> &dyn ReadableConfig;

    /// Flink `getClassLoader`: the registry the factories are discovered in.
    fn factory_registry(&self) -> &FactoryRegistry;

    /// Flink `isTemporary`.
    fn is_temporary(&self) -> bool;

    /// Flink `getPhysicalRowDataType`.
    fn physical_row_data_type(&self) -> DataType {
        self.catalog_table().schema().clone()
    }

    /// Flink `getPrimaryKeyIndexes`.
    fn primary_key_indexes(&self) -> Vec<i32> {
        self.catalog_table().primary_key_indexes()
    }
}

/// Flink `DynamicTableFactory`.
pub trait DynamicTableFactory: Factory {
    /// Flink `forwardOptions`.
    fn forward_options(&self) -> Vec<OptionRef> {
        Vec::new()
    }
}

/// Flink `DynamicTableSourceFactory`. The failure is a `ValidationException`, which
/// the table creation helpers catch and wrap.
pub trait DynamicTableSourceFactory: DynamicTableFactory {
    /// Flink `createDynamicTableSource`.
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException>;
}

/// Flink `DynamicTableSinkFactory`.
pub trait DynamicTableSinkFactory: DynamicTableFactory {
    /// Flink `createDynamicTableSink`.
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException>;
}
