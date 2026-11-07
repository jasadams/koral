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
// Modified for Koral from flink-table-common table/connector at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The declarations a table factory produces: sources, sinks, their runtime
//! providers and the formats they use.
//!
//! Not ported: `ParallelismProvider`, readable and writable metadata, the
//! abilities, lookup and search sources, `TypeInformation`, `DataStructureConverter`,
//! `ProviderContext`, and the input-format, output-format and transformation
//! providers. The contexts keep only what has no runtime-type dependency.

pub mod format;
pub mod sink;
pub mod source;
