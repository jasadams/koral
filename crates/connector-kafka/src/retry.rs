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
// Modified for Koral from the retriable-error handling of kafka-clients (RetriableException, default.api.timeout.ms)
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! Retries of the broker queries a restarting or re-electing cluster fails transiently.
//!
//! `kafka-clients` retries a retriable failure (a leader that is not available yet, a
//! coordinator that is loading, a connection that is down) inside a call until the call's
//! `default.api.timeout.ms` elapses. `librdkafka` returns the first such failure of its
//! synchronous queries, so the queries are retried here for the same period.

use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::time::{Duration, Instant};

/// How long a retriable failure is retried: `default.api.timeout.ms`.
pub(crate) const API_TIMEOUT: Duration = Duration::from_secs(60);
const BACKOFF: Duration = Duration::from_millis(100);

/// Whether the broker or the connection may answer the same request later.
pub(crate) fn is_retriable(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::NotLeaderForPartition
                | RDKafkaErrorCode::LeaderNotAvailable
                | RDKafkaErrorCode::BrokerNotAvailable
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::NetworkException
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::NotEnoughReplicas
                | RDKafkaErrorCode::NotEnoughReplicasAfterAppend
        )
    )
}

/// Runs `operation` until it succeeds, fails with a failure that is not retriable, or `timeout`
/// elapsed.
pub(crate) fn retrying<T>(
    timeout: Duration,
    mut operation: impl FnMut() -> Result<T, KafkaError>,
) -> Result<T, KafkaError> {
    let deadline = Instant::now() + timeout;
    loop {
        match operation() {
            Err(error) if is_retriable(&error) && Instant::now() < deadline => {
                std::thread::sleep(BACKOFF);
            }
            other => return other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn retriable() -> KafkaError {
        KafkaError::MetadataFetch(RDKafkaErrorCode::NotLeaderForPartition)
    }

    #[test]
    fn a_retriable_failure_is_retried_until_the_call_succeeds() {
        let calls = Cell::new(0);
        let result = retrying(Duration::from_secs(10), || {
            calls.set(calls.get() + 1);
            if calls.get() < 3 {
                Err(retriable())
            } else {
                Ok(calls.get())
            }
        });
        assert_eq!(result.unwrap(), 3);
    }

    #[test]
    fn a_failure_that_is_not_retriable_is_returned_at_once() {
        let calls = Cell::new(0);
        let result: Result<(), KafkaError> = retrying(Duration::from_secs(10), || {
            calls.set(calls.get() + 1);
            Err(KafkaError::MetadataFetch(
                RDKafkaErrorCode::UnknownTopicOrPartition,
            ))
        });
        assert!(result.is_err());
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn a_retriable_failure_is_returned_when_the_timeout_elapsed() {
        let calls = Cell::new(0);
        let result: Result<(), KafkaError> = retrying(Duration::ZERO, || {
            calls.set(calls.get() + 1);
            Err(retriable())
        });
        assert!(result.is_err());
        assert_eq!(calls.get(), 1);
    }

    #[test]
    fn the_retriable_conditions_are_the_transient_broker_and_connection_failures() {
        for code in [
            RDKafkaErrorCode::NotLeaderForPartition,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::BrokerNotAvailable,
            RDKafkaErrorCode::RequestTimedOut,
            RDKafkaErrorCode::NetworkException,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::Resolve,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::CoordinatorNotAvailable,
            RDKafkaErrorCode::NotCoordinator,
            RDKafkaErrorCode::CoordinatorLoadInProgress,
            RDKafkaErrorCode::NotEnoughReplicas,
            RDKafkaErrorCode::NotEnoughReplicasAfterAppend,
        ] {
            assert!(is_retriable(&KafkaError::MetadataFetch(code)), "{code:?}");
        }
        for code in [
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::OffsetOutOfRange,
            RDKafkaErrorCode::InvalidGroupId,
        ] {
            assert!(!is_retriable(&KafkaError::MetadataFetch(code)), "{code:?}");
        }
        assert!(!is_retriable(&KafkaError::Canceled));
    }
}
