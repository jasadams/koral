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
// Modified for Koral from flink-table-common table/catalog/ObjectIdentifier.java and
// table/utils/EncodingUtils.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `ObjectIdentifier`: the unique name of a table, view or model.
//!
//! Not ported: `toObjectPath` (`ObjectPath` belongs to the catalog API) and Java
//! serialization.

use crate::error::TableException;
use std::fmt;

/// Flink's `UNKNOWN`: the catalog and database name of an anonymous identifier.
pub const UNKNOWN: &str = "<UNKNOWN>";

const ANONYMOUS_MESSAGE: &str = "This ObjectIdentifier instance refers to an anonymous object, \
     hence it cannot be converted to ObjectPath and cannot be serialized.";

/// Flink `ObjectIdentifier`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ObjectIdentifier {
    catalog_name: Option<String>,
    database_name: Option<String>,
    object_name: String,
}

/// Flink `EncodingUtils.escapeIdentifier`: backticks around the name, with backticks
/// inside doubled.
pub fn escape_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

impl ObjectIdentifier {
    /// Flink `of`. A catalog or database named `<UNKNOWN>` is an uncaught
    /// `IllegalArgumentException` in Flink, so it panics here.
    pub fn of(
        catalog_name: impl Into<String>,
        database_name: impl Into<String>,
        object_name: impl Into<String>,
    ) -> Self {
        let catalog_name = catalog_name.into();
        let database_name = database_name.into();
        assert!(
            catalog_name != UNKNOWN && database_name != UNKNOWN,
            "Catalog or database cannot be named '{UNKNOWN}'"
        );
        Self {
            catalog_name: Some(catalog_name),
            database_name: Some(database_name),
            object_name: object_name.into(),
        }
    }

    /// Flink's package-private `ofAnonymous`, public here because the planner and the
    /// tests that use it live in other crates.
    pub fn of_anonymous(object_name: impl Into<String>) -> Self {
        Self {
            catalog_name: None,
            database_name: None,
            object_name: object_name.into(),
        }
    }

    /// Flink `getCatalogName`: `<UNKNOWN>` for an anonymous identifier.
    pub fn catalog_name(&self) -> &str {
        self.catalog_name.as_deref().unwrap_or(UNKNOWN)
    }

    /// Flink `getDatabaseName`: `<UNKNOWN>` for an anonymous identifier.
    pub fn database_name(&self) -> &str {
        match (&self.catalog_name, &self.database_name) {
            (Some(_), Some(database)) => database,
            _ => UNKNOWN,
        }
    }

    /// Flink `getObjectName`.
    pub fn object_name(&self) -> &str {
        &self.object_name
    }

    /// Flink `toList`.
    pub fn to_list(&self) -> Vec<String> {
        match &self.catalog_name {
            None => vec![self.object_name.clone()],
            Some(_) => vec![
                self.catalog_name().to_owned(),
                self.database_name().to_owned(),
                self.object_name.clone(),
            ],
        }
    }

    /// Flink `asSerializableString`; an anonymous identifier throws `TableException`.
    pub fn as_serializable_string(&self) -> Result<String, TableException> {
        match (&self.catalog_name, &self.database_name) {
            (Some(catalog), Some(database)) => Ok(format!(
                "{}.{}.{}",
                escape_identifier(catalog),
                escape_identifier(database),
                escape_identifier(&self.object_name)
            )),
            _ => Err(TableException::new(ANONYMOUS_MESSAGE)),
        }
    }

    /// Flink `asSummaryString`.
    pub fn as_summary_string(&self) -> String {
        match (&self.catalog_name, &self.database_name) {
            (Some(catalog), Some(database)) => {
                format!("{catalog}.{database}.{}", self.object_name)
            }
            _ => self.object_name.clone(),
        }
    }
}

impl fmt::Display for ObjectIdentifier {
    /// Flink `toString`: the object name when anonymous, the escaped path otherwise.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.as_serializable_string() {
            Ok(text) => formatter.write_str(&text),
            Err(_) => formatter.write_str(&self.object_name),
        }
    }
}
