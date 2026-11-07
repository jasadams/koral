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
//! Flink `TestDynamicTableSourceFactory`, `TestDynamicTableSinkFactory`,
//! `TestDynamicTableSourceOnlyFactory`, `TestDynamicTableSinkOnlyFactory` and the two
//! conflicting factories. Where Flink returns null or throws
//! `UnsupportedOperationException` the creation methods return a `ValidationException`.

use crate::connector::sink::DynamicTableSink;
use crate::connector::source::DynamicTableSource;
use crate::error::ValidationException;
use crate::factories::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, Factory,
};
use crate::options::OptionRef;
use crate::test_utils::test_dynamic_table_factory::TestDynamicTableFactory;

macro_rules! plain_factory {
    ($name:ident, $identifier:expr, $options:ident, $delegate:ident) => {
        pub struct $name {
            $delegate: TestDynamicTableFactory,
        }

        impl Default for $name {
            fn default() -> Self {
                Self {
                    $delegate: TestDynamicTableFactory::new(),
                }
            }
        }

        impl Factory for $name {
            fn factory_identifier(&self) -> &str {
                $identifier
            }
            fn required_options(&self) -> Vec<OptionRef> {
                self.$delegate.required_options()
            }
            fn optional_options(&self) -> Vec<OptionRef> {
                self.$delegate.optional_options()
            }
        }

        impl DynamicTableFactory for $name {}
    };
}

plain_factory!(TestDynamicTableSourceFactory, "test", options, delegate);
plain_factory!(TestDynamicTableSinkFactory, "test", options, delegate);

impl DynamicTableSourceFactory for TestDynamicTableSourceFactory {
    fn create_dynamic_table_source(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        self.delegate.create_dynamic_table_source(context)
    }
}

impl DynamicTableSinkFactory for TestDynamicTableSinkFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        self.delegate.create_dynamic_table_sink(context)
    }
}

macro_rules! empty_factory {
    ($name:ident, $identifier:expr) => {
        #[derive(Default)]
        pub struct $name;

        impl Factory for $name {
            fn factory_identifier(&self) -> &str {
                $identifier
            }
            fn required_options(&self) -> Vec<OptionRef> {
                Vec::new()
            }
            fn optional_options(&self) -> Vec<OptionRef> {
                Vec::new()
            }
        }

        impl DynamicTableFactory for $name {}
    };
}

empty_factory!(TestDynamicTableSourceOnlyFactory, "source-only");
empty_factory!(TestDynamicTableSinkOnlyFactory, "sink-only");
empty_factory!(TestConflictingDynamicTableFactory1, "conflicting");
empty_factory!(TestConflictingDynamicTableFactory2, "conflicting");

impl DynamicTableSourceFactory for TestDynamicTableSourceOnlyFactory {
    fn create_dynamic_table_source(
        &self,
        _context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
        Err(ValidationException::new(
            "The source-only test factory creates no source.",
        ))
    }
}

impl DynamicTableSinkFactory for TestDynamicTableSinkOnlyFactory {
    fn create_dynamic_table_sink(
        &self,
        _context: &dyn DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
        Err(ValidationException::new(
            "The sink-only test factory creates no sink.",
        ))
    }
}

macro_rules! conflicting {
    ($name:ident) => {
        impl DynamicTableSourceFactory for $name {
            fn create_dynamic_table_source(
                &self,
                _context: &dyn DynamicTableFactoryContext,
            ) -> Result<Box<dyn DynamicTableSource>, ValidationException> {
                Err(ValidationException::new("Unsupported operation."))
            }
        }

        impl DynamicTableSinkFactory for $name {
            fn create_dynamic_table_sink(
                &self,
                _context: &dyn DynamicTableFactoryContext,
            ) -> Result<Box<dyn DynamicTableSink>, ValidationException> {
                Err(ValidationException::new("Unsupported operation."))
            }
        }
    };
}

conflicting!(TestConflictingDynamicTableFactory1);
conflicting!(TestConflictingDynamicTableFactory2);
