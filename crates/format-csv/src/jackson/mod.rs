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
// limitations under the License.

//! The part of `jackson-dataformat-csv` that Flink's CSV format reads through.

pub(crate) mod bootstrap;
pub(crate) mod decoder;
pub(crate) mod error;
pub(crate) mod generator;
pub(crate) mod parser;
pub(crate) mod schema;
pub(crate) mod utf8_reader;

#[cfg(test)]
mod tests;
