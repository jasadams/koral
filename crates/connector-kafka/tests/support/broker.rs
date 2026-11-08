//! The broker harness lives in the crate (`test_utils`) so that the conformance crate's
//! end-to-end tests use the same one.
#![allow(unused_imports)]

pub use koral_connector_kafka::test_utils::{
    Broker, CONTAINER_LABEL, CONTAINER_PREFIX, DrainedRecord, IMAGE,
};
