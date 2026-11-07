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
// Modified for Koral from flink-table-common table/catalog/{CatalogTable,
// ResolvedCatalogTable,ResolvedSchema}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! A resolved table as a factory sees it, reduced to its schema, primary key,
//! partition keys and options.
//!
//! Not ported: comments, computed and metadata columns, watermarks, constraint names,
//! table distribution and the catalog-table kinds. The schema is the physical row, so
//! Flink's `toPhysicalRowDataType` is the schema itself, and the columns and keys are
//! not validated against each other (the catalog does that in Flink).

use koral_connector_api::config::GlobalConfiguration;
use koral_types::BoundSchema;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// Flink `DataType`, reduced to the row type of a bound schema.
pub type DataType = Arc<BoundSchema>;

/// Flink `ResolvedCatalogTable`.
#[derive(Clone)]
pub struct ResolvedCatalogTable {
    schema: DataType,
    primary_key: Vec<String>,
    partition_keys: Vec<String>,
    options: BTreeMap<String, String>,
}

impl ResolvedCatalogTable {
    pub fn new(schema: DataType, options: BTreeMap<String, String>) -> Self {
        Self {
            schema,
            primary_key: Vec::new(),
            partition_keys: Vec::new(),
            options,
        }
    }

    /// Sets the primary key columns.
    pub fn with_primary_key<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.primary_key = columns.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the partition keys.
    pub fn with_partition_keys<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.partition_keys = keys.into_iter().map(Into::into).collect();
        self
    }

    /// Flink `getResolvedSchema().toPhysicalRowDataType()`.
    pub fn schema(&self) -> &DataType {
        &self.schema
    }

    /// Flink `getResolvedSchema().getPrimaryKey()` columns; empty without a key.
    pub fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    /// Flink `getPartitionKeys`.
    pub fn partition_keys(&self) -> &[String] {
        &self.partition_keys
    }

    /// Flink `getOptions`.
    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.options
    }

    /// Flink `getPrimaryKeyIndexes`: the position of each key column in the row, and
    /// `-1` for a column the row does not have, as `List.indexOf` returns.
    pub fn primary_key_indexes(&self) -> Vec<i32> {
        let fields = self.schema.arrow().fields();
        self.primary_key
            .iter()
            .map(|column| {
                fields
                    .iter()
                    .position(|field| field.name() == column)
                    .and_then(|index| i32::try_from(index).ok())
                    .unwrap_or(-1)
            })
            .collect()
    }
}

impl fmt::Debug for ResolvedCatalogTable {
    /// Option values under a sensitive key are not printed.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let options: BTreeMap<&String, &str> = self
            .options
            .iter()
            .map(|(key, value)| {
                let shown = if GlobalConfiguration::is_sensitive(key, &[]) {
                    GlobalConfiguration::HIDDEN_CONTENT
                } else {
                    value.as_str()
                };
                (key, shown)
            })
            .collect();
        formatter
            .debug_struct("ResolvedCatalogTable")
            .field("schema", &self.schema)
            .field("primary_key", &self.primary_key)
            .field("partition_keys", &self.partition_keys)
            .field("options", &options)
            .finish()
    }
}
