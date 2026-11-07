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
// Modified for Koral from the flink-table-common test fixtures
// table/factories/{TestDynamicTableFactory,TestFormatFactory,utils/FactoryMocks,
// TestDynamicTableSourceFactory,TestDynamicTableSinkFactory,
// TestDynamicTableSourceOnlyFactory,TestDynamicTableSinkOnlyFactory,
// TestConflictingDynamicTableFactory1,TestConflictingDynamicTableFactory2}.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Test factories, formats and a registry that contains them. Enabled by the
//! `test-utils` feature, which no production build uses.
//!
//! Differences from the Flink fixtures: the runtime decoder and encoder types are the
//! small [`TestDecoder`] and [`TestEncoder`] instead of Flink's serialization schemas;
//! the schema is passed to the mock helpers because building one needs an Arrow
//! dependency this crate does not have in production; the readable-metadata map of the
//! test format must be empty, because readable metadata is not ported; and the mock
//! sources and sinks, whose methods return null in Flink, return fixed values.

pub mod factory_mocks;
pub mod other_factories;
pub mod test_dynamic_table_factory;
pub mod test_format_factory;
