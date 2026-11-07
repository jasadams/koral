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
// Modified for Koral from flink-table-common table/api/{ValidationException,
// TableException}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The table API exceptions a ported caller catches.

use std::error::Error;
use std::fmt;

macro_rules! table_error {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug)]
        pub struct $name {
            message: String,
            cause: Option<Box<dyn Error + Send + Sync>>,
        }

        impl $name {
            pub fn new(message: impl Into<String>) -> Self {
                Self {
                    message: message.into(),
                    cause: None,
                }
            }

            /// The `(message, cause)` constructor.
            pub fn with_cause(
                message: impl Into<String>,
                cause: impl Into<Box<dyn Error + Send + Sync>>,
            ) -> Self {
                Self {
                    message: message.into(),
                    cause: Some(cause.into()),
                }
            }

            pub fn message(&self) -> &str {
                &self.message
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.message)
            }
        }

        impl Error for $name {
            fn source(&self) -> Option<&(dyn Error + 'static)> {
                self.cause.as_deref().map(|cause| cause as &(dyn Error + 'static))
            }
        }
    };
}

table_error!(
    /// Flink `ValidationException`: a table program or its options are invalid.
    ValidationException
);
table_error!(
    /// Flink `TableException`.
    TableException
);
