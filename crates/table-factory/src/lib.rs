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
// Modified for Koral from flink-table-common at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The table factory and format interfaces of Flink's `flink-table-common`: the
//! factory contracts, the source and sink declarations a factory produces, the
//! format interfaces, the table identifier and the validation error, and the row
//! data types (`data`), logical types (`logical_type`) and `BigDecimal` parsing
//! (`big_decimal`) the record formats read and write.
//!
//! Factories are discovered through an explicit [`FactoryRegistry`] carried on the
//! factory context; there is no global registry and no class loading.
#![forbid(unsafe_code)]

pub mod big_decimal;
pub mod catalog;
pub mod changelog;
pub mod connector;
pub mod data;
pub mod error;
pub mod factories;
pub mod factory_util;
pub mod identifier;
pub mod logical_type;
pub mod options;
pub mod registry;
#[cfg(feature = "test-utils")]
pub mod test_utils;

pub use catalog::{DataType, ResolvedCatalogTable};
pub use changelog::{ChangelogMode, ChangelogModeBuilder};
pub use error::{TableException, ValidationException};
pub use identifier::ObjectIdentifier;
pub use options::{OptionHandle, OptionRef, erase};
pub use registry::{FactoryEntry, FactoryKind, FactoryRegistry, Registered};
