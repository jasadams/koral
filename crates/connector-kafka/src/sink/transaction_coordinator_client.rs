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
//! The one request the Kafka client library cannot make: end a transaction that another
//! producer opened.
//!
//! Flink's `KafkaCommitter` commits a prepared transaction from any process: it builds a
//! producer with the transactional id, writes the producer id and epoch the writer recorded into
//! the producer's private transaction manager (`FlinkKafkaInternalProducer.resumeTransaction`)
//! and calls `commitTransaction`, which sends one `EndTxn` request to the transaction
//! coordinator. `librdkafka` has no way to resume a transaction: `init_transactions` on the
//! transactional id aborts the open one. So this module sends that `EndTxn` itself, with the
//! producer id and epoch of the committable, to the coordinator that `FindCoordinator` names.
//!
//! The Kafka protocol is spoken directly over a plain TCP connection with the oldest request
//! versions that carry what is needed (`FindCoordinator` v1, `EndTxn` v1, neither flexible), after
//! `ApiVersions` v0 has shown that the broker offers them. Neither TLS nor SASL is implemented,
//! as the `librdkafka` build of this crate has neither.

use crate::types::Properties;
use koral_connector_api::SinkError;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

const API_KEY_FIND_COORDINATOR: i16 = 10;
const API_KEY_END_TXN: i16 = 26;
const API_KEY_API_VERSIONS: i16 = 18;
const FIND_COORDINATOR_VERSION: i16 = 1;
const END_TXN_VERSION: i16 = 1;
const COORDINATOR_KEY_TYPE_TRANSACTION: i8 = 1;
const CLIENT_ID: &str = "koral-kafka-committer";
const RETRY_BACKOFF: Duration = Duration::from_millis(100);
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

// Kafka error codes.
const NONE: i16 = 0;
const REQUEST_TIMED_OUT: i16 = 7;
const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const INVALID_PRODUCER_EPOCH: i16 = 47;
const INVALID_TXN_STATE: i16 = 48;
const UNKNOWN_PRODUCER_ID: i16 = 59;
const CONCURRENT_TRANSACTIONS: i16 = 51;
const PRODUCER_FENCED: i16 = 90;

/// Why a transaction could not be ended, in the classes `KafkaCommitter` tells apart.
#[derive(Debug)]
pub enum EndTransactionError {
    /// A `RetriableException`: the request may be tried again later.
    Retriable(String),
    /// `ProducerFencedException`: another producer has taken over the transactional id.
    ProducerFenced(String),
    /// `InvalidTxnStateException`: the transaction is in a state that does not allow the
    /// request, most likely it was aborted.
    InvalidTxnState(String),
    /// `UnknownProducerIdException`.
    UnknownProducerId(String),
    /// Any other `Exception`: the data may be lost and the attempt fails.
    Other(SinkError),
}

impl fmt::Display for EndTransactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Retriable(message)
            | Self::ProducerFenced(message)
            | Self::InvalidTxnState(message)
            | Self::UnknownProducerId(message) => f.write_str(message),
            Self::Other(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for EndTransactionError {}

impl EndTransactionError {
    fn other(message: impl Into<String>) -> Self {
        Self::Other(message.into().into())
    }

    fn from_io(context: &str, error: &io::Error) -> Self {
        // A broken connection is one the next attempt may mend.
        Self::Retriable(format!("{context}: {error}"))
    }
}

/// The address of a broker.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BrokerAddress {
    host: String,
    port: u16,
}

impl BrokerAddress {
    fn connect(&self, deadline: Instant) -> io::Result<TcpStream> {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "no address");
        for address in (self.host.as_str(), self.port).to_socket_addrs()? {
            let left = deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1));
            match TcpStream::connect_timeout(&address, left.min(IO_TIMEOUT)) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(IO_TIMEOUT))?;
                    stream.set_write_timeout(Some(IO_TIMEOUT))?;
                    stream.set_nodelay(true)?;
                    return Ok(stream);
                }
                Err(error) => last = error,
            }
        }
        Err(last)
    }
}

impl fmt::Display for BrokerAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.host, self.port)
    }
}

/// Parses `host:port`, `[v6]:port`, with or without a `PLAINTEXT://` prefix; without a port the
/// Kafka default, 9092, is used.
fn parse_bootstrap_server(entry: &str) -> Result<BrokerAddress, EndTransactionError> {
    let entry = entry.trim();
    let entry = match entry.split_once("://") {
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case("plaintext") => rest,
        Some((scheme, _)) => {
            return Err(EndTransactionError::other(format!(
                "The security protocol {scheme} of bootstrap server {entry} is not supported: the transaction coordinator client speaks plaintext only"
            )));
        }
        None => entry,
    };
    let (host, port) = entry.rsplit_once(':').unwrap_or((entry, "9092"));
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = port.parse::<u16>().map_err(|_| {
        EndTransactionError::other(format!("Invalid bootstrap server address: {entry}"))
    })?;
    if host.is_empty() {
        return Err(EndTransactionError::other(format!(
            "Invalid bootstrap server address: {entry}"
        )));
    }
    Ok(BrokerAddress {
        host: host.to_owned(),
        port,
    })
}

/// Sends `EndTxn` requests to the transaction coordinator of a cluster.
#[derive(Clone, Debug)]
pub struct TransactionCoordinatorClient {
    bootstrap_servers: Vec<BrokerAddress>,
    max_block: Duration,
    retry_backoff: Duration,
}

impl TransactionCoordinatorClient {
    /// A client for the cluster of the producer properties.
    ///
    /// A `security.protocol` other than `PLAINTEXT` is an error: the protocol is not implemented,
    /// and the producers of the sink cannot use it either.
    pub fn new(properties: &Properties) -> Result<Self, SinkError> {
        if let Some(protocol) = properties.get_property("security.protocol")
            && !protocol.eq_ignore_ascii_case("plaintext")
        {
            return Err(format!(
                "security.protocol={protocol} is not supported: the Kafka sink commits transactions over plaintext connections only"
            )
            .into());
        }
        let bootstrap = properties
            .get_property("bootstrap.servers")
            .ok_or("bootstrap.servers is not set")?;
        let bootstrap_servers = bootstrap
            .split(',')
            .filter(|entry| !entry.trim().is_empty())
            .map(parse_bootstrap_server)
            .collect::<Result<Vec<_>, _>>()?;
        if bootstrap_servers.is_empty() {
            return Err("bootstrap.servers is empty".into());
        }
        Ok(Self {
            bootstrap_servers,
            max_block: super::flink_kafka_internal_producer::max_block(properties)?,
            retry_backoff: RETRY_BACKOFF,
        })
    }

    /// Commits the transaction that the producer `producer_id` with `epoch` opened for
    /// `transactional_id`, waiting for the coordinator to finish the commit the way
    /// `KafkaProducer.commitTransaction` does: a request that finds the coordinator busy or
    /// not yet loaded is repeated until `max.block.ms` has passed, which is then a retriable
    /// failure. Committing a transaction that is already committed with the same epoch
    /// succeeds.
    pub fn commit_transaction(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
    ) -> Result<(), EndTransactionError> {
        // `resumeTransaction`: `checkState(producerId >= 0 && epoch >= 0, "Incorrect values for
        // producerId %s and epoch %s")`
        if producer_id < 0 || epoch < 0 {
            return Err(EndTransactionError::other(format!(
                "Incorrect values for producerId {producer_id} and epoch {epoch}"
            )));
        }
        if transactional_id.len() > usize::try_from(i16::MAX).unwrap_or(0) {
            return Err(EndTransactionError::other(format!(
                "The transactional id is {} bytes long; Kafka strings are at most {} bytes",
                transactional_id.len(),
                i16::MAX
            )));
        }
        let deadline = Instant::now() + self.max_block;
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            match self.end_transaction_once(transactional_id, producer_id, epoch, true, deadline) {
                Ok(()) => return Ok(()),
                Err(EndTransactionError::Retriable(message)) => {
                    if Instant::now() + self.retry_backoff >= deadline {
                        return Err(EndTransactionError::Retriable(format!(
                            "Timeout expired after {}ms while waiting for the commit of transaction {transactional_id} ({attempts} attempts); the last failure was: {message}",
                            self.max_block.as_millis()
                        )));
                    }
                    std::thread::sleep(self.retry_backoff);
                }
                Err(other) => return Err(other),
            }
        }
    }

    fn end_transaction_once(
        &self,
        transactional_id: &str,
        producer_id: i64,
        epoch: i16,
        commit: bool,
        deadline: Instant,
    ) -> Result<(), EndTransactionError> {
        let coordinator = self.find_coordinator(transactional_id, deadline)?;
        let mut connection = Connection::open(&coordinator, deadline)?;
        connection.require_versions(&[(API_KEY_END_TXN, END_TXN_VERSION)])?;
        let mut body = Vec::new();
        put_string(&mut body, transactional_id);
        body.extend(producer_id.to_be_bytes());
        body.extend(epoch.to_be_bytes());
        body.push(u8::from(commit));
        let response = connection.request(API_KEY_END_TXN, END_TXN_VERSION, &body)?;
        // throttle_time_ms: INT32, error_code: INT16
        let mut reader = Reader::new(&response);
        let _throttle_time_ms = reader.int32()?;
        let error_code = reader.int16()?;
        match error_code {
            NONE => Ok(()),
            code => Err(map_end_txn_error(
                code,
                transactional_id,
                producer_id,
                epoch,
            )),
        }
    }

    /// `FindCoordinator` (type transaction) at the first bootstrap server that answers.
    fn find_coordinator(
        &self,
        transactional_id: &str,
        deadline: Instant,
    ) -> Result<BrokerAddress, EndTransactionError> {
        let mut last = EndTransactionError::other("no bootstrap server");
        for server in &self.bootstrap_servers {
            let result = (|| {
                let mut connection = Connection::open(server, deadline)?;
                connection
                    .require_versions(&[(API_KEY_FIND_COORDINATOR, FIND_COORDINATOR_VERSION)])?;
                let mut body = Vec::new();
                put_string(&mut body, transactional_id);
                body.push(COORDINATOR_KEY_TYPE_TRANSACTION as u8);
                let response = connection.request(
                    API_KEY_FIND_COORDINATOR,
                    FIND_COORDINATOR_VERSION,
                    &body,
                )?;
                // throttle_time_ms: INT32, error_code: INT16, error_message: NULLABLE_STRING,
                // node_id: INT32, host: STRING, port: INT32
                let mut reader = Reader::new(&response);
                let _throttle_time_ms = reader.int32()?;
                let error_code = reader.int16()?;
                let error_message = reader.nullable_string()?;
                let _node_id = reader.int32()?;
                let host = reader.string()?;
                let port = reader.int32()?;
                match error_code {
                    NONE => Ok(BrokerAddress {
                        host,
                        port: u16::try_from(port).map_err(|_| {
                            EndTransactionError::other(format!(
                                "The coordinator of transaction {transactional_id} has an invalid port {port}"
                            ))
                        })?,
                    }),
                    COORDINATOR_LOAD_IN_PROGRESS | COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR
                    | REQUEST_TIMED_OUT => Err(EndTransactionError::Retriable(format!(
                        "The coordinator of transaction {transactional_id} is not available (error {error_code}{})",
                        error_message.map(|m| format!(": {m}")).unwrap_or_default()
                    ))),
                    code => Err(EndTransactionError::other(format!(
                        "Finding the coordinator of transaction {transactional_id} failed with error {code}{}",
                        error_message.map(|m| format!(": {m}")).unwrap_or_default()
                    ))),
                }
            })();
            match result {
                Ok(address) => return Ok(address),
                Err(error) => last = error,
            }
        }
        Err(last)
    }
}

/// Kafka's mapping of an `EndTxn` error code, as `TransactionManager.EndTxnHandler` and
/// `Errors` have it, into the classes `KafkaCommitter` catches.
fn map_end_txn_error(
    code: i16,
    transactional_id: &str,
    producer_id: i64,
    epoch: i16,
) -> EndTransactionError {
    let what =
        format!("transaction {transactional_id} of producer {producer_id} with epoch {epoch}");
    match code {
        CONCURRENT_TRANSACTIONS => EndTransactionError::Retriable(format!(
            "The producer attempted to update {what} while another concurrent operation on the same transaction was ongoing"
        )),
        COORDINATOR_LOAD_IN_PROGRESS => EndTransactionError::Retriable(format!(
            "The coordinator of {what} is loading and hence can't process requests"
        )),
        COORDINATOR_NOT_AVAILABLE => {
            EndTransactionError::Retriable(format!("The coordinator of {what} is not available"))
        }
        NOT_COORDINATOR => EndTransactionError::Retriable(format!(
            "This is not the correct coordinator for {what}"
        )),
        REQUEST_TIMED_OUT => {
            EndTransactionError::Retriable(format!("The request for {what} timed out"))
        }
        // Old coordinators answer INVALID_PRODUCER_EPOCH where new ones say PRODUCER_FENCED.
        INVALID_PRODUCER_EPOCH | PRODUCER_FENCED => EndTransactionError::ProducerFenced(format!(
            "There is a newer producer with the same transactionalId which fences the current one ({what})"
        )),
        INVALID_TXN_STATE => EndTransactionError::InvalidTxnState(format!(
            "The producer attempted a transactional operation in an invalid state ({what})"
        )),
        UNKNOWN_PRODUCER_ID => EndTransactionError::UnknownProducerId(format!(
            "This exception is raised by the broker if it could not locate the producer metadata associated with the producerId in question ({what})"
        )),
        code => EndTransactionError::other(format!(
            "The broker answered EndTxn for {what} with error code {code}"
        )),
    }
}

/// One connection to one broker.
struct Connection {
    stream: TcpStream,
    correlation_id: i32,
    address: BrokerAddress,
    versions: Option<Vec<(i16, i16, i16)>>,
}

impl Connection {
    fn open(address: &BrokerAddress, deadline: Instant) -> Result<Self, EndTransactionError> {
        let stream = address.connect(deadline).map_err(|error| {
            EndTransactionError::from_io(&format!("Connecting to {address}"), &error)
        })?;
        Ok(Self {
            stream,
            correlation_id: 0,
            address: address.clone(),
            versions: None,
        })
    }

    /// Fails unless the broker offers each `(api key, version)`.
    fn require_versions(&mut self, required: &[(i16, i16)]) -> Result<(), EndTransactionError> {
        if self.versions.is_none() {
            let response = self.request(API_KEY_API_VERSIONS, 0, &[])?;
            let mut reader = Reader::new(&response);
            let error_code = reader.int16()?;
            if error_code != NONE {
                return Err(EndTransactionError::Retriable(format!(
                    "ApiVersions at {} failed with error {error_code}",
                    self.address
                )));
            }
            let count = reader.int32()?;
            let mut versions = Vec::new();
            for _ in 0..count {
                let key = reader.int16()?;
                let min = reader.int16()?;
                let max = reader.int16()?;
                versions.push((key, min, max));
            }
            self.versions = Some(versions);
        }
        let offered = self.versions.as_deref().unwrap_or_default();
        for &(key, version) in required {
            let supported = offered
                .iter()
                .any(|&(k, min, max)| k == key && min <= version && version <= max);
            if !supported {
                return Err(EndTransactionError::other(format!(
                    "The broker at {} does not offer version {version} of API {key}",
                    self.address
                )));
            }
        }
        Ok(())
    }

    /// One request and its response body (without the correlation id).
    fn request(
        &mut self,
        api_key: i16,
        api_version: i16,
        body: &[u8],
    ) -> Result<Vec<u8>, EndTransactionError> {
        self.correlation_id = self.correlation_id.wrapping_add(1);
        let mut message = Vec::with_capacity(body.len() + 32);
        message.extend(api_key.to_be_bytes());
        message.extend(api_version.to_be_bytes());
        message.extend(self.correlation_id.to_be_bytes());
        put_string(&mut message, CLIENT_ID);
        message.extend(body);
        let context = format!("Request {api_key} to {}", self.address);
        let size = i32::try_from(message.len())
            .map_err(|_| EndTransactionError::other("request too large"))?;
        self.stream
            .write_all(&size.to_be_bytes())
            .and_then(|()| self.stream.write_all(&message))
            .map_err(|error| EndTransactionError::from_io(&context, &error))?;
        let mut size = [0u8; 4];
        self.stream
            .read_exact(&mut size)
            .map_err(|error| EndTransactionError::from_io(&context, &error))?;
        let size = usize::try_from(i32::from_be_bytes(size))
            .ok()
            .filter(|&size| (4..=MAX_RESPONSE_BYTES).contains(&size))
            .ok_or_else(|| {
                EndTransactionError::other(format!("{context}: invalid response size"))
            })?;
        let mut response = vec![0u8; size];
        self.stream
            .read_exact(&mut response)
            .map_err(|error| EndTransactionError::from_io(&context, &error))?;
        let correlation = i32::from_be_bytes([response[0], response[1], response[2], response[3]]);
        if correlation != self.correlation_id {
            return Err(EndTransactionError::other(format!(
                "{context}: correlation id {correlation} does not match {}",
                self.correlation_id
            )));
        }
        response.drain(..4);
        Ok(response)
    }
}

fn put_string(buffer: &mut Vec<u8>, value: &str) {
    // Kafka strings are at most i16::MAX bytes; a transactional id is limited far below.
    let length = i16::try_from(value.len()).unwrap_or(i16::MAX);
    buffer.extend(length.to_be_bytes());
    buffer.extend(&value.as_bytes()[..usize::try_from(length).unwrap_or(0)]);
}

struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], EndTransactionError> {
        if self.bytes.len() < count {
            return Err(EndTransactionError::other("truncated response"));
        }
        let (head, tail) = self.bytes.split_at(count);
        self.bytes = tail;
        Ok(head)
    }

    fn int16(&mut self) -> Result<i16, EndTransactionError> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    fn int32(&mut self) -> Result<i32, EndTransactionError> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn nullable_string(&mut self) -> Result<Option<String>, EndTransactionError> {
        let length = self.int16()?;
        if length < 0 {
            return Ok(None);
        }
        let b = self.take(length as usize)?;
        Ok(Some(String::from_utf8_lossy(b).into_owned()))
    }

    fn string(&mut self) -> Result<String, EndTransactionError> {
        self.nullable_string()?
            .ok_or_else(|| EndTransactionError::other("null string in response"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    /// A broker that answers `ApiVersions`, `FindCoordinator` and `EndTxn` from a script.
    type EndTxnRequests = Arc<Mutex<Vec<(String, i64, i16, bool)>>>;

    struct FakeBroker {
        port: u16,
        end_txn_requests: EndTxnRequests,
        find_requests: Arc<AtomicUsize>,
        find_key_types: Arc<Mutex<Vec<(String, i8)>>>,
    }

    struct Script {
        /// `EndTxn` error codes in the order they are answered; the last one repeats.
        end_txn_errors: Vec<i16>,
        /// `FindCoordinator` error codes in the order they are answered; the last repeats.
        find_errors: Vec<i16>,
        /// Whether `EndTxn` v1 is offered.
        offers_end_txn: bool,
    }

    impl Script {
        fn new(end_txn_errors: Vec<i16>) -> Self {
            Self {
                end_txn_errors,
                find_errors: vec![0],
                offers_end_txn: true,
            }
        }
    }

    fn start(script: Script) -> FakeBroker {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let end_txn_requests = Arc::new(Mutex::new(Vec::new()));
        let find_requests = Arc::new(AtomicUsize::new(0));
        let find_key_types = Arc::new(Mutex::new(Vec::new()));
        let find_log = find_key_types.clone();
        let end_log = end_txn_requests.clone();
        let find_count = find_requests.clone();
        let end_count = Arc::new(AtomicUsize::new(0));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let end_log = end_log.clone();
                let find_count = find_count.clone();
                let find_log = find_log.clone();
                let end_count = end_count.clone();
                let end_errors = script.end_txn_errors.clone();
                let find_errors = script.find_errors.clone();
                let offers = script.offers_end_txn;
                std::thread::spawn(move || {
                    loop {
                        let mut size = [0u8; 4];
                        if stream.read_exact(&mut size).is_err() {
                            return;
                        }
                        let mut message = vec![0u8; i32::from_be_bytes(size) as usize];
                        if stream.read_exact(&mut message).is_err() {
                            return;
                        }
                        let api = i16::from_be_bytes([message[0], message[1]]);
                        let corr = &message[4..8];
                        let client_len = i16::from_be_bytes([message[8], message[9]]) as usize;
                        let body = &message[10 + client_len..];
                        let mut response = corr.to_vec();
                        match api {
                            API_KEY_API_VERSIONS => {
                                response.extend(0i16.to_be_bytes());
                                let mut apis: Vec<(i16, i16, i16)> =
                                    vec![(API_KEY_API_VERSIONS, 0, 3)];
                                apis.push((API_KEY_FIND_COORDINATOR, 0, 4));
                                if offers {
                                    apis.push((API_KEY_END_TXN, 0, 5));
                                }
                                response.extend((apis.len() as i32).to_be_bytes());
                                for (key, min, max) in apis {
                                    response.extend(key.to_be_bytes());
                                    response.extend(min.to_be_bytes());
                                    response.extend(max.to_be_bytes());
                                }
                            }
                            API_KEY_FIND_COORDINATOR => {
                                let mut r = Reader::new(body);
                                let key = r.string().unwrap();
                                let key_type = r.take(1).unwrap()[0] as i8;
                                find_log.lock().unwrap().push((key, key_type));
                                let n = find_count.fetch_add(1, Ordering::SeqCst);
                                let code = find_errors[n.min(find_errors.len() - 1)];
                                response.extend(0i32.to_be_bytes());
                                response.extend(code.to_be_bytes());
                                response.extend((-1i16).to_be_bytes());
                                response.extend(1i32.to_be_bytes());
                                put_string(&mut response, "127.0.0.1");
                                response.extend(i32::from(self_port(&stream)).to_be_bytes());
                            }
                            API_KEY_END_TXN => {
                                let mut r = Reader::new(body);
                                let id = r.string().unwrap();
                                let pid =
                                    i64::from_be_bytes(r.take(8).unwrap().try_into().unwrap());
                                let epoch = r.int16().unwrap();
                                let commit = r.take(1).unwrap()[0] != 0;
                                end_log.lock().unwrap().push((id, pid, epoch, commit));
                                let n = end_count.fetch_add(1, Ordering::SeqCst);
                                let code = end_errors[n.min(end_errors.len() - 1)];
                                response.extend(0i32.to_be_bytes());
                                response.extend(code.to_be_bytes());
                            }
                            _ => return,
                        }
                        let mut framed = (response.len() as i32).to_be_bytes().to_vec();
                        framed.extend(response);
                        if stream.write_all(&framed).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        FakeBroker {
            port,
            end_txn_requests,
            find_requests,
            find_key_types,
        }
    }

    fn self_port(stream: &TcpStream) -> u16 {
        stream.local_addr().unwrap().port()
    }

    fn client(broker: &FakeBroker, max_block_ms: u64) -> TransactionCoordinatorClient {
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", format!("127.0.0.1:{}", broker.port));
        properties.set_property("max.block.ms", max_block_ms.to_string());
        let mut client = TransactionCoordinatorClient::new(&properties).unwrap();
        client.retry_backoff = Duration::from_millis(5);
        client
    }

    #[test]
    fn a_commit_sends_the_producer_id_and_epoch_of_the_committable() {
        let broker = start(Script::new(vec![0]));
        client(&broker, 5000)
            .commit_transaction("prefix-3-9", 4_000_000_000, 7)
            .unwrap();
        assert_eq!(
            broker.end_txn_requests.lock().unwrap().clone(),
            vec![("prefix-3-9".to_owned(), 4_000_000_000, 7, true)]
        );
    }

    #[test]
    fn the_coordinator_is_looked_up_by_the_transactional_id_as_a_transaction_coordinator() {
        let broker = start(Script::new(vec![0]));
        client(&broker, 5000)
            .commit_transaction("prefix-3-9", 1, 0)
            .unwrap();
        // key type 1 is the transaction coordinator (0 would be a group coordinator)
        assert_eq!(
            broker.find_key_types.lock().unwrap().clone(),
            vec![("prefix-3-9".to_owned(), 1)]
        );
    }

    #[test]
    fn a_negative_producer_id_or_epoch_is_refused_before_anything_is_sent() {
        let broker = start(Script::new(vec![0]));
        for (producer_id, epoch) in [(-1, 0), (0, -1), (i64::MIN, 5)] {
            let error = client(&broker, 5000)
                .commit_transaction("t", producer_id, epoch)
                .unwrap_err();
            assert!(matches!(error, EndTransactionError::Other(_)), "{error}");
            assert_eq!(
                error.to_string(),
                format!("Incorrect values for producerId {producer_id} and epoch {epoch}")
            );
        }
        assert!(broker.end_txn_requests.lock().unwrap().is_empty());
        assert_eq!(broker.find_requests.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_busy_coordinator_is_asked_again_until_it_is_done() {
        let broker = start(Script::new(vec![
            CONCURRENT_TRANSACTIONS,
            COORDINATOR_LOAD_IN_PROGRESS,
            NOT_COORDINATOR,
            0,
        ]));
        client(&broker, 5000).commit_transaction("t", 1, 0).unwrap();
        assert_eq!(broker.end_txn_requests.lock().unwrap().len(), 4);
    }

    #[test]
    fn a_coordinator_that_stays_busy_is_a_retriable_timeout_after_max_block() {
        let broker = start(Script::new(vec![CONCURRENT_TRANSACTIONS]));
        let started = Instant::now();
        let error = client(&broker, 200)
            .commit_transaction("t", 1, 0)
            .unwrap_err();
        assert!(
            matches!(error, EndTransactionError::Retriable(_)),
            "{error}"
        );
        assert!(
            error.to_string().starts_with("Timeout expired after 200ms"),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn the_error_codes_map_to_the_classes_of_kafka_committer() {
        for (code, expected) in [
            (INVALID_PRODUCER_EPOCH, "ProducerFenced"),
            (PRODUCER_FENCED, "ProducerFenced"),
            (INVALID_TXN_STATE, "InvalidTxnState"),
            (UNKNOWN_PRODUCER_ID, "UnknownProducerId"),
            (53, "Other"),
            (49, "Other"),
            (-1, "Other"),
            (9999, "Other"),
        ] {
            let broker = start(Script::new(vec![code]));
            let error = client(&broker, 5000)
                .commit_transaction("t", 1, 0)
                .unwrap_err();
            let class = match error {
                EndTransactionError::Retriable(_) => "Retriable",
                EndTransactionError::ProducerFenced(_) => "ProducerFenced",
                EndTransactionError::InvalidTxnState(_) => "InvalidTxnState",
                EndTransactionError::UnknownProducerId(_) => "UnknownProducerId",
                EndTransactionError::Other(_) => "Other",
            };
            assert_eq!(class, expected, "error code {code}");
            // none of them is repeated
            assert_eq!(
                broker.end_txn_requests.lock().unwrap().len(),
                1,
                "error code {code}"
            );
        }
    }

    #[test]
    fn a_coordinator_lookup_that_is_not_ready_is_asked_again() {
        let mut script = Script::new(vec![0]);
        script.find_errors = vec![COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR, 0];
        let broker = start(script);
        client(&broker, 5000).commit_transaction("t", 1, 0).unwrap();
        assert_eq!(broker.find_requests.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn a_broker_without_end_txn_is_a_failure_that_is_not_retried() {
        let mut script = Script::new(vec![0]);
        script.offers_end_txn = false;
        let broker = start(script);
        let error = client(&broker, 5000)
            .commit_transaction("t", 1, 0)
            .unwrap_err();
        assert!(matches!(error, EndTransactionError::Other(_)), "{error}");
        assert!(
            error
                .to_string()
                .contains("does not offer version 1 of API 26"),
            "{error}"
        );
    }

    #[test]
    fn an_unreachable_cluster_is_retriable() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", format!("127.0.0.1:{port}"));
        properties.set_property("max.block.ms", "150");
        let error = TransactionCoordinatorClient::new(&properties)
            .unwrap()
            .commit_transaction("t", 1, 0)
            .unwrap_err();
        assert!(
            matches!(error, EndTransactionError::Retriable(_)),
            "{error}"
        );
    }

    #[test]
    fn only_plaintext_is_supported() {
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", "a:1");
        properties.set_property("security.protocol", "SASL_SSL");
        assert!(
            TransactionCoordinatorClient::new(&properties)
                .unwrap_err()
                .to_string()
                .contains("plaintext connections only")
        );
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", "SSL://a:1");
        let error = TransactionCoordinatorClient::new(&properties).unwrap_err();
        assert!(error.to_string().contains("plaintext only"), "{error}");
    }

    #[test]
    fn bootstrap_servers_are_parsed() {
        assert_eq!(
            parse_bootstrap_server(" PLAINTEXT://h:9093 ").unwrap(),
            BrokerAddress {
                host: "h".into(),
                port: 9093
            }
        );
        assert_eq!(
            parse_bootstrap_server("[::1]:9092").unwrap(),
            BrokerAddress {
                host: "::1".into(),
                port: 9092
            }
        );
        assert!(parse_bootstrap_server("h:notaport").is_err());
        assert!(parse_bootstrap_server(":9092").is_err());
    }

    #[test]
    fn a_missing_or_empty_bootstrap_list_is_an_error() {
        assert!(TransactionCoordinatorClient::new(&Properties::new()).is_err());
        let mut properties = Properties::new();
        properties.set_property("bootstrap.servers", " , ");
        assert!(TransactionCoordinatorClient::new(&properties).is_err());
    }
}
