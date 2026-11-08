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
// Modified for Koral from flink-file-sink-common streaming/api/functions/sink/filesystem/OutputFileConfig.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `OutputFileConfig`.

/// Flink `OutputFileConfig`: the prefix and the suffix of the part file names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputFileConfig {
    part_prefix: String,
    part_suffix: String,
}

impl OutputFileConfig {
    /// The constructor; Java's `checkNotNull` has no counterpart for a `String`.
    pub fn new(part_prefix: impl Into<String>, part_suffix: impl Into<String>) -> Self {
        Self {
            part_prefix: part_prefix.into(),
            part_suffix: part_suffix.into(),
        }
    }

    /// `getPartPrefix`.
    pub fn get_part_prefix(&self) -> &str {
        &self.part_prefix
    }

    /// `getPartSuffix`.
    pub fn get_part_suffix(&self) -> &str {
        &self.part_suffix
    }

    /// `builder`.
    pub fn builder() -> OutputFileConfigBuilder {
        OutputFileConfigBuilder::new()
    }
}

/// Flink `OutputFileConfig.OutputFileConfigBuilder`: the prefix is `part` and the suffix empty
/// unless set.
#[derive(Clone, Debug)]
pub struct OutputFileConfigBuilder {
    part_prefix: String,
    part_suffix: String,
}

impl OutputFileConfigBuilder {
    const DEFAULT_PART_PREFIX: &'static str = "part";
    const DEFAULT_PART_SUFFIX: &'static str = "";

    fn new() -> Self {
        Self {
            part_prefix: Self::DEFAULT_PART_PREFIX.to_owned(),
            part_suffix: Self::DEFAULT_PART_SUFFIX.to_owned(),
        }
    }

    /// `withPartPrefix`.
    pub fn with_part_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.part_prefix = prefix.into();
        self
    }

    /// `withPartSuffix`.
    pub fn with_part_suffix(mut self, suffix: impl Into<String>) -> Self {
        self.part_suffix = suffix.into();
        self
    }

    /// `build`.
    pub fn build(self) -> OutputFileConfig {
        OutputFileConfig::new(self.part_prefix, self.part_suffix)
    }
}
