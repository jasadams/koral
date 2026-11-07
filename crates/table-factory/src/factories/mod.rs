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
// Modified for Koral from flink-table-common table/factories at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The factory contracts. A factory declares its identifier and options; table
//! factories create sources and sinks, and format factories create formats.
//!
//! Not ported: the catalog, catalog-store, module, model-provider and secret-store
//! factories, the deserialization and serialization format-factory subclasses, and
//! `DynamicTableFactory.Context.getEnrichmentOptions`.

mod factory;
mod table;

pub use factory::{DecodingFormatFactory, EncodingFormatFactory, Factory, FormatFactory};
pub use table::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory,
};
