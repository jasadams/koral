//! Integration tests, in one binary so DataFusion is linked once.
//!
//! The broker tests need KORAL_TEST_BROKER set to a Kafka-compatible broker.

mod identity;
mod kafka;
mod merge;
mod sessions;
mod windows;
