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
// Modified for Koral from flink-connector-files compression/StandardDeCompressors.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The file-name part of Flink's `StandardDeCompressors`.
//!
//! The decompressors themselves are not ported: they need deflate/gzip, bzip2 and xz
//! decoder dependencies, and adding them is an owner decision; none is in the workspace.
//! A file whose name ends with one of these
//! suffixes is therefore reported as unsupported when it is opened for reading; reading
//! its compressed bytes as if they were plain data would produce wrong records.

/// The file name suffixes of the standard decompressors, in Flink's registration order
/// (`deflate`, `gz`, `gzip`, `bz2`, `xz`). They are matched without a dot.
pub fn get_common_suffixes() -> &'static [&'static str] {
    &["deflate", "gz", "gzip", "bz2", "xz"]
}

/// `getDecompressorForFileName`, reduced to the suffix that selects the decompressor.
pub fn get_decompressor_suffix_for_file_name(file_name: &str) -> Option<&'static str> {
    get_common_suffixes()
        .iter()
        .copied()
        .find(|suffix| file_name.ends_with(suffix))
}
