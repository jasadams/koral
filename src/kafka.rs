//! A small Kafka client: just what a streaming job needs.
//!
//! Koral assigns partitions itself and keeps source offsets in its own
//! checkpoints (as Flink does), so the client needs no consumer groups: only
//! metadata, offset lookup, fetch and produce. It is pure Rust, built on the
//! `kafka-protocol` crate, and decodes every compression codec Kafka uses.

use anyhow::{Context, Result, anyhow, bail};
use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::compression::{Decompressor, Gzip, Snappy};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
pub(crate) use kafka_protocol::records::Compression;
use kafka_protocol::records::RecordBatchDecoder;
use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::io::Read;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::Instant;

mod batch;
mod producer;
#[cfg(test)]
pub(crate) mod test_broker;

pub(crate) use producer::{Producer, ProducerConfig};

const METADATA_VERSION: i16 = 9;
const LIST_OFFSETS_VERSION: i16 = 5;
const FETCH_VERSION: i16 = 11;
const PRODUCE_VERSION: i16 = 8;
const MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;
/// How long to wait for a connection, and for the answer to a request: the defaults of
/// Kafka's clients (`socket.connection.setup.timeout.ms` and `request.timeout.ms`). A
/// sink's table sets the latter for its writes. No other request asks the broker to hold
/// it for longer: a fetch waits half a second for data.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// One record read from or written to Kafka.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
}

/// The result of a fetch: committed data records and where the next fetch starts.
#[derive(Debug, Default)]
pub struct Fetched {
    pub records: Vec<Record>,
    /// The offset after the last batch returned, or `None` if nothing complete was returned.
    /// Control markers and aborted records advance it even though they are not data.
    pub next_offset: Option<i64>,
}

/// The most bytes one fetch may ask the broker to return for a request and for its one
/// partition, in compressed bytes: Kafka's `fetch.max.bytes` and
/// `max.partition.fetch.bytes`. The broker still returns a first batch larger than either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchLimits {
    pub max_bytes: i32,
    pub partition_max_bytes: i32,
}

/// A fetch response's record batches, still compressed: `records` is exactly what the
/// broker sent, and [`FetchRecords`] unpacks it one record batch at a time.
#[derive(Debug)]
pub struct RawFetch {
    pub records: Bytes,
    /// The offset the fetch asked for; records before it are skipped.
    pub from_offset: i64,
    /// The aborted transactions the broker listed: `(producer_id, first_offset)`.
    pub aborted: Vec<(i64, i64)>,
}

/// Counts the unpacked bytes of the record batches being decoded, as soon as a batch's
/// payload is decompressed and until the caller releases them. A batch whose decoding
/// fails is released here.
pub trait Unpacked {
    fn hold(&self, bytes: usize);
    fn release(&self, bytes: usize);
}

/// One record batch decoded from a [`FetchRecords`], with the unpacked bytes it still holds.
#[derive(Debug)]
pub struct DecodedBatch {
    pub records: Vec<Record>,
    /// The offset after the last complete batch decoded so far.
    pub next_offset: Option<i64>,
    /// Decompressed payload bytes whose lifetime the caller must release.
    pub held: usize,
}

/// Unpacks the compressed record batches of one fetch, one batch at a time, keeping the
/// open aborted-transaction state across batches.
pub struct FetchRecords {
    data: Bytes,
    from_offset: i64,
    aborted: std::iter::Peekable<std::vec::IntoIter<(i64, i64)>>,
    aborting: std::collections::HashSet<i64>,
    next_offset: Option<i64>,
}

impl FetchRecords {
    pub fn new(fetch: RawFetch) -> Self {
        let mut aborted = fetch.aborted;
        aborted.sort_by_key(|(_, first)| *first);
        FetchRecords {
            data: fetch.records,
            from_offset: fetch.from_offset,
            aborted: aborted.into_iter().peekable(),
            aborting: std::collections::HashSet::new(),
            next_offset: None,
        }
    }

    /// The offset after the last complete batch decoded so far.
    pub fn next_offset(&self) -> Option<i64> {
        self.next_offset
    }

    /// Decode the next complete record batch, or `None` when only a trailing partial batch
    /// (or nothing) remains. Control records and records before the fetch offset or of
    /// aborted transactions are skipped, while control records still update the open
    /// aborted-transaction state. The unpacked payload is reported to `unpacked` before
    /// its records are decoded.
    pub fn next_batch(&mut self, unpacked: &dyn Unpacked) -> Result<Option<DecodedBatch>> {
        if self.data.remaining() < 12 {
            return Ok(None);
        }
        {
            let batch_len = i32::from_be_bytes(self.data[8..12].try_into().unwrap()) as usize;
            if self.data.remaining() < 12 + batch_len {
                return Ok(None);
            }
            let wire_len = 12 + batch_len;
            let mut batch = self.data.split_to(wire_len);
            // The batch header's last offset covers compacted-away records too.
            let base = i64::from_be_bytes(batch[0..8].try_into().unwrap());
            let last_delta = i32::from_be_bytes(batch[23..27].try_into().unwrap());
            let end = base + last_delta as i64 + 1;
            let held = Cell::new(0usize);
            let decoded = RecordBatchDecoder::decode_with_custom_compression(
                &mut batch,
                Some(|compressed: &mut Bytes, compression: Compression| {
                    let compressed_len = compressed.len();
                    let out = decompress(compressed, compression)?;
                    // The uncompressed record data plus the raw batch frame and header:
                    // everything unpacked is counted, and even an empty batch counts its
                    // header.
                    let bytes = out.len() + (wire_len - compressed_len);
                    unpacked.hold(bytes);
                    held.set(bytes);
                    Ok(out)
                }),
            );
            let held = held.get();
            let set = match decoded {
                Ok(set) => set,
                Err(e) => {
                    if held > 0 {
                        unpacked.release(held);
                    }
                    return Err(e);
                }
            };
            let mut records = Vec::new();
            for r in set.records {
                while self.aborted.peek().is_some_and(|(_, first)| *first <= r.offset) {
                    let (pid, _) = self.aborted.next().expect("peeked");
                    self.aborting.insert(pid);
                }
                if r.control {
                    // Control record key: version (i16) then type (i16); type 0 is ABORT.
                    let is_abort = r.key.as_ref().is_some_and(|k| k.len() >= 4 && k[2..4] == [0, 0]);
                    if is_abort {
                        self.aborting.remove(&r.producer_id);
                    }
                    continue;
                }
                if r.offset < self.from_offset || (r.transactional && self.aborting.contains(&r.producer_id)) {
                    continue;
                }
                records.push(Record {
                    offset: r.offset,
                    timestamp: r.timestamp,
                    key: r.key,
                    value: r.value,
                });
            }
            // Batches that end at or before the wanted offset advance nothing: the next
            // fetch starts at the wanted offset at least.
            let next = end.max(self.from_offset);
            self.next_offset = Some(self.next_offset.map_or(next, |n| n.max(next)));
            Ok(Some(DecodedBatch {
                records,
                next_offset: self.next_offset,
                held,
            }))
        }
    }

    /// Decode every complete batch and collect its committed data records, as the
    /// convenience API of [`Client::fetch`] returns them.
    pub fn decode_all(mut self) -> Result<Fetched> {
        struct NoHold;
        impl Unpacked for NoHold {
            fn hold(&self, _: usize) {}
            fn release(&self, _: usize) {}
        }
        let mut records = Vec::new();
        while let Some(batch) = self.next_batch(&NoHold)? {
            records.extend(batch.records);
        }
        Ok(Fetched {
            records,
            next_offset: self.next_offset,
        })
    }
}

/// Where the next fetch of a partition starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartOffset {
    Earliest,
    Latest,
    At(i64),
}

struct Connection {
    address: String,
    /// `None` once an exchange has not completed: the connection is then closed, so what
    /// the broker still sends is never read as the answer to another request.
    stream: Option<TcpStream>,
    correlation: i32,
}

impl Connection {
    async fn open(address: &str) -> Result<Self> {
        let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address))
            .await
            .unwrap_or_else(|_| {
                Err(timed_out(format!(
                    "no connection within {} s",
                    CONNECT_TIMEOUT.as_secs()
                )))
            })
            .with_context(|| format!("connect to Kafka at {address}"))?;
        stream.set_nodelay(true)?;
        Ok(Connection {
            address: address.to_string(),
            stream: Some(stream),
            correlation: 0,
        })
    }

    /// One request and its answer. A failed or cancelled exchange closes the connection.
    async fn send<R: Request>(&mut self, version: i16, request: &R, timeout: Duration) -> Result<R::Response> {
        let mut stream = self.stream.take().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                format!("the connection to Kafka at {} was closed", self.address),
            )
        })?;
        let response = tokio::time::timeout(timeout, self.exchange(&mut stream, version, request))
            .await
            .map_err(|_| {
                timed_out(format!(
                    "Kafka at {} did not answer within {} ms",
                    self.address,
                    timeout.as_millis()
                ))
            })??;
        self.stream = Some(stream);
        Ok(response)
    }

    async fn exchange<R: Request>(&mut self, stream: &mut TcpStream, version: i16, request: &R) -> Result<R::Response> {
        self.correlation += 1;
        let mut header = RequestHeader::default();
        header.request_api_key = R::KEY;
        header.request_api_version = version;
        header.correlation_id = self.correlation;
        header.client_id = Some(StrBytes::from_static_str("koral"));
        let mut buf = BytesMut::new();
        header.encode(&mut buf, R::header_version(version))?;
        request.encode(&mut buf, version)?;
        stream.write_i32(buf.len() as i32).await?;
        stream.write_all(&buf).await?;
        let len = stream.read_i32().await? as usize;
        if len > MAX_RESPONSE_BYTES {
            bail!("Kafka response of {len} bytes is too large");
        }
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await?;
        let mut body = Bytes::from(body);
        let response_header = ResponseHeader::decode(&mut body, R::Response::header_version(version))?;
        if response_header.correlation_id != self.correlation {
            bail!("Kafka response out of order");
        }
        R::Response::decode(&mut body, version)
    }
}

/// A Kafka client for one cluster. Requests to a partition go to its leader.
pub struct Client {
    bootstrap: Vec<String>,
    /// The server that answered the last metadata request: the next one asks it first, so
    /// one that does not answer is not waited for again and again.
    answering: Mutex<Option<String>>,
    brokers: Mutex<HashMap<i32, String>>,
    leaders: Mutex<HashMap<(String, i32), i32>>,
    connections: Mutex<HashMap<String, std::sync::Arc<Mutex<Connection>>>>,
}

impl Client {
    pub fn new(bootstrap_servers: &str) -> Self {
        Client {
            bootstrap: bootstrap_servers.split(',').map(|s| s.trim().to_string()).collect(),
            answering: Mutex::new(None),
            brokers: Mutex::new(HashMap::new()),
            leaders: Mutex::new(HashMap::new()),
            connections: Mutex::new(HashMap::new()),
        }
    }

    async fn connection(&self, address: &str) -> Result<std::sync::Arc<Mutex<Connection>>> {
        if let Some(c) = self.connections.lock().await.get(address) {
            return Ok(c.clone());
        }
        // Opened with the map unlocked: an address that does not answer keeps nobody
        // else waiting.
        let c = std::sync::Arc::new(Mutex::new(Connection::open(address).await?));
        let mut connections = self.connections.lock().await;
        Ok(connections.entry(address.to_string()).or_insert(c).clone())
    }

    /// Forget a connection after an I/O error so the next request reconnects.
    async fn drop_connection(&self, address: &str) {
        self.connections.lock().await.remove(address);
    }

    async fn send_to<R: Request>(&self, address: &str, version: i16, request: &R) -> Result<R::Response> {
        let connection = self.connection(address).await.map_err(retriable_if_io)?;
        let result = connection
            .lock()
            .await
            .send(version, request, REQUEST_TIMEOUT)
            .await
            .with_context(|| format!("request to Kafka at {address}"));
        if result.is_err() {
            self.drop_connection(address).await;
        }
        // A dropped or refused connection (for example a broker restart) is worth
        // retrying; a malformed response or a refused request is not.
        result.map_err(retriable_if_io)
    }

    /// Run a partition request, other than a fetch, retrying for a while when the partition's leader is not
    /// ready or has moved, or the connection dropped, as Kafka clients do. Between tries
    /// the leader is looked up again. Any other error is returned at once.
    async fn retrying<T, F, Fut>(&self, topic: &str, partition: i32, request: F) -> Result<T>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let deadline = Instant::now() + RETRY_FOR;
        loop {
            match request().await {
                Err(e) if e.is::<Retriable>() && Instant::now() < deadline => {
                    tracing::debug!(topic, partition, "retrying: {e:#}");
                    self.leaders.lock().await.remove(&(topic.to_string(), partition));
                    tokio::time::sleep(RETRY_BACKOFF).await;
                }
                // Still failing when the time to retry is over.
                Err(e) if e.is::<Retriable>() => return Err(e.context(format!("partition {topic}-{partition}"))),
                other => return other,
            }
        }
    }

    /// Partition count of a topic. Refreshes broker and leader information.
    /// With `create`, the broker may create a missing topic (as a producer would);
    /// a source passes `false` so a missing topic is an error, as in Flink.
    pub async fn partitions(&self, topic: &str, create: bool) -> Result<i32> {
        // A topic being created, or a partition without a leader yet, is retried
        // for a while, as Kafka clients do.
        let retriable = [
            kafka_protocol::ResponseError::LeaderNotAvailable.code(),
            kafka_protocol::ResponseError::UnknownTopicOrPartition.code(),
        ];
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let (code, partitions) = self.metadata(topic, create, &BTreeSet::new()).await?;
            let waiting = code != 0 || partitions.is_none();
            if !waiting {
                return Ok(partitions.unwrap());
            }
            let may_retry = retriable.contains(&code) || code == 0;
            let creating = create || code != kafka_protocol::ResponseError::UnknownTopicOrPartition.code();
            if !(may_retry && creating) || std::time::Instant::now() >= deadline {
                bail!("topic {topic}: {}", error_name(code));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Whether `topic` exists (asking does not create it).
    pub async fn topic_exists(&self, topic: &str) -> Result<bool> {
        let (code, _) = self.metadata(topic, false, &BTreeSet::new()).await?;
        Ok(code != kafka_protocol::ResponseError::UnknownTopicOrPartition.code())
    }

    /// One metadata request, to the bootstrap servers and the brokers already learnt from
    /// them. Those in `avoid` have just failed to answer, so they are asked only when no
    /// other does. Returns the topic error and, once every partition has a leader, the
    /// partition count.
    async fn metadata(&self, topic: &str, create: bool, avoid: &BTreeSet<String>) -> Result<(i16, Option<i32>)> {
        let mut request = MetadataRequest::default();
        let mut t = kafka_protocol::messages::metadata_request::MetadataRequestTopic::default();
        t.name = Some(TopicName(StrBytes::from_string(topic.to_string())));
        request.topics = Some(vec![t]);
        request.allow_auto_topic_creation = create;
        let mut last_error = anyhow!("no bootstrap servers");
        let answering = self.answering.lock().await.clone();
        let known: Vec<String> = self.brokers.lock().await.values().cloned().collect();
        // The configured names may be other names for the brokers to avoid, so after a
        // failure the brokers learnt, whose names can be told apart, are asked first.
        let learnt = known
            .iter()
            .filter(|server| !avoid.is_empty() && !avoid.contains(*server));
        let answered = answering.iter().filter(|server| known.contains(server));
        let mut servers: Vec<&String> = Vec::new();
        for server in answered
            .chain(learnt)
            .chain(&answering)
            .chain(&self.bootstrap)
            .chain(&known)
        {
            if !servers.contains(&server) {
                servers.push(server);
            }
        }
        // A stable sort: otherwise the order above is kept.
        servers.sort_by_key(|server| avoid.contains(*server));
        for server in servers {
            match self.send_to(server, METADATA_VERSION, &request).await {
                Ok(response) => {
                    *self.answering.lock().await = Some(server.clone());
                    let mut brokers = self.brokers.lock().await;
                    for b in &response.brokers {
                        brokers.insert(b.node_id.0, format!("{}:{}", b.host, b.port));
                    }
                    let t = response
                        .topics
                        .first()
                        .ok_or_else(|| anyhow!("no metadata for topic {topic}"))?;
                    if t.error_code != 0 {
                        return Ok((t.error_code, None));
                    }
                    let mut leaders = self.leaders.lock().await;
                    for p in t.partitions.iter().filter(|p| p.leader_id.0 >= 0) {
                        leaders.insert((topic.to_string(), p.partition_index), p.leader_id.0);
                    }
                    if t.partitions.is_empty() || t.partitions.iter().any(|p| p.leader_id.0 < 0) {
                        return Ok((0, None));
                    }
                    return Ok((0, Some(t.partitions.len() as i32)));
                }
                Err(e) => last_error = e,
            }
        }
        Err(last_error)
    }

    /// The address of a partition's leader. Failing to find it is retriable: requests
    /// only go to partitions already seen, so metadata that does not know the topic or
    /// leader yet (just after creation, or during a leader change) is lagging.
    async fn leader(&self, topic: &str, partition: i32) -> Result<String> {
        let known = self.leaders.lock().await.get(&(topic.to_string(), partition)).copied();
        let node = match known {
            Some(n) => n,
            None => {
                // One request: another partition without a leader does not hold this up.
                let (code, _) = self
                    .metadata(topic, false, &BTreeSet::new())
                    .await
                    .map_err(Retriable::wrap)?;
                if code != 0 {
                    return Err(fetch_error(format!("metadata of topic {topic}"), code));
                }
                *self
                    .leaders
                    .lock()
                    .await
                    .get(&(topic.to_string(), partition))
                    .ok_or_else(|| Retriable::wrap(anyhow!("{topic}-{partition} has no leader")))?
            }
        };
        self.brokers
            .lock()
            .await
            .get(&node)
            .cloned()
            .ok_or_else(|| Retriable::wrap(anyhow!("unknown broker {node}")))
    }

    /// The address of a partition's leader, if the last metadata named one.
    async fn cached_leader(&self, topic: &str, partition: i32) -> Option<String> {
        let node = self
            .leaders
            .lock()
            .await
            .get(&(topic.to_string(), partition))
            .copied()?;
        self.brokers.lock().await.get(&node).cloned()
    }

    /// Ask once for the topic's leaders, keeping those there are.
    async fn refresh_leaders(&self, topic: &str, avoid: &BTreeSet<String>) -> Result<()> {
        let (code, _) = self.metadata(topic, false, avoid).await?;
        if code != 0 {
            bail!("metadata of topic {topic}: {}", error_name(code));
        }
        Ok(())
    }

    /// Resolve a start position to a concrete offset.
    pub async fn resolve_offset(&self, topic: &str, partition: i32, start: StartOffset) -> Result<i64> {
        self.retrying(topic, partition, || self.resolve_offset_once(topic, partition, start))
            .await
    }

    async fn resolve_offset_once(&self, topic: &str, partition: i32, start: StartOffset) -> Result<i64> {
        let timestamp = match start {
            StartOffset::At(offset) => return Ok(offset),
            StartOffset::Earliest => -2,
            StartOffset::Latest => -1,
        };
        let mut p = ListOffsetsPartition::default();
        p.partition_index = partition;
        p.timestamp = timestamp;
        p.current_leader_epoch = -1;
        let mut t = ListOffsetsTopic::default();
        t.name = TopicName(StrBytes::from_string(topic.to_string()));
        t.partitions.push(p);
        let mut request = ListOffsetsRequest::default();
        request.replica_id = BrokerId(-1);
        request.isolation_level = 1;
        request.topics.push(t);
        let leader = self.leader(topic, partition).await?;
        let response = self.send_to(&leader, LIST_OFFSETS_VERSION, &request).await?;
        let p = response
            .topics
            .first()
            .and_then(|t| t.partitions.first())
            .ok_or_else(|| anyhow!("empty ListOffsets response"))?;
        if p.error_code != 0 {
            return Err(partition_error(
                format!("list offsets {topic}-{partition} at {leader}"),
                p.error_code,
            ));
        }
        Ok(p.offset)
    }

    /// Read committed records at or after `offset`, waiting up to `max_wait` for data.
    ///
    /// Like Kafka's consumer, it keeps trying for as long as the partition cannot be read:
    /// a broker that does not answer, a connection that fails, a leader that is moving or
    /// unknown. It warns while that lasts. Only an error that trying again cannot put right
    /// is returned. The caller stops it by dropping it.
    pub async fn fetch(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
        max_wait: Duration,
    ) -> Result<Fetched> {
        let limits = FetchLimits {
            max_bytes,
            partition_max_bytes: max_bytes,
        };
        FetchRecords::new(self.fetch_raw(topic, partition, offset, limits, max_wait).await?).decode_all()
    }

    /// Read a fetch response's compressed record batches at or after `offset`, waiting up to
    /// `max_wait` for data. Like [`Self::fetch`], it keeps trying for as long as the
    /// partition cannot be read.
    pub async fn fetch_raw(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        limits: FetchLimits,
        max_wait: Duration,
    ) -> Result<RawFetch> {
        // When the partition stopped being readable, and when that was last said.
        let mut failing: Option<(Instant, Instant)> = None;
        loop {
            let asked = Instant::now();
            match self.fetch_once(topic, partition, offset, limits, max_wait).await {
                Err(e) if e.is::<Retriable>() => {
                    let now = Instant::now();
                    // Failing since the first request that failed was sent.
                    let (since, warned) = failing.map_or((asked, None), |(since, warned)| (since, Some(warned)));
                    let warned = match warned {
                        Some(at) if now.duration_since(at) < WARN_EVERY => at,
                        _ => {
                            tracing::warn!(
                                topic,
                                partition,
                                failing_for_s = now.duration_since(since).as_secs(),
                                "cannot read, still trying: {e:#}"
                            );
                            now
                        }
                    };
                    failing = Some((since, warned));
                    self.leaders.lock().await.remove(&(topic.to_string(), partition));
                    tokio::time::sleep(RETRY_BACKOFF).await;
                }
                result => {
                    if let (Some((since, _)), Ok(_)) = (failing, &result) {
                        tracing::warn!(
                            topic,
                            partition,
                            failed_for_s = since.elapsed().as_secs(),
                            "reading again"
                        );
                    }
                    return result;
                }
            }
        }
    }

    async fn fetch_once(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        limits: FetchLimits,
        max_wait: Duration,
    ) -> Result<RawFetch> {
        let mut p = FetchPartition::default();
        p.partition = partition;
        p.fetch_offset = offset;
        p.current_leader_epoch = -1;
        p.log_start_offset = -1;
        p.partition_max_bytes = limits.partition_max_bytes;
        let mut t = FetchTopic::default();
        t.topic = TopicName(StrBytes::from_string(topic.to_string()));
        t.partitions.push(p);
        let mut request = FetchRequest::default();
        request.replica_id = BrokerId(-1);
        request.max_wait_ms = max_wait.as_millis() as i32;
        request.min_bytes = 1;
        request.max_bytes = limits.max_bytes;
        request.isolation_level = 1;
        request.session_epoch = -1;
        request.topics.push(t);
        let leader = self.leader(topic, partition).await?;
        let response = self.send_to(&leader, FETCH_VERSION, &request).await?;
        if response.error_code != 0 {
            // About the request as a whole: Kafka's consumer sends another.
            return Err(Retriable::wrap(anyhow!(
                "fetch {topic}-{partition} from {leader}: {}",
                error_name(response.error_code)
            )));
        }
        let data = response
            .responses
            .first()
            .and_then(|t| t.partitions.first())
            .ok_or_else(|| anyhow!("empty fetch response"))?;
        if data.error_code != 0 {
            return Err(fetch_error(
                format!("fetch {topic}-{partition} from {leader}"),
                data.error_code,
            ));
        }
        let aborted: Vec<(i64, i64)> = data
            .aborted_transactions
            .iter()
            .flatten()
            .map(|a| (a.producer_id.0, a.first_offset))
            .collect();
        Ok(RawFetch {
            records: data.records.clone().unwrap_or_default(),
            from_offset: offset,
            aborted,
        })
    }

    /// Write records to one partition as a single batch, waiting for all replicas. Sinks
    /// write through `producer::Producer`; this is a single write, such as seeds a topic.
    /// Returns the offset of the first record. A retried write may be written twice
    /// (at-least-once), as with any Kafka producer without idempotence.
    pub async fn produce(&self, topic: &str, partition: i32, records: &[Record]) -> Result<i64> {
        self.retrying(topic, partition, || self.produce_once(topic, partition, records))
            .await
    }

    async fn produce_once(&self, topic: &str, partition: i32, records: &[Record]) -> Result<i64> {
        if records.is_empty() {
            return Ok(-1);
        }
        let mut batch = batch::BatchBuilder::new(usize::MAX);
        for r in records {
            batch.append(r.timestamp, r.key.as_deref(), r.value.as_deref());
        }
        let request = produce_request(topic, [(partition, batch.close().bytes)], REQUEST_TIMEOUT);
        let leader = self.leader(topic, partition).await?;
        let response = self.send_to(&leader, PRODUCE_VERSION, &request).await?;
        let p = response
            .responses
            .first()
            .and_then(|t| t.partition_responses.first())
            .ok_or_else(|| anyhow!("empty produce response"))?;
        if p.error_code != 0 {
            return Err(partition_error(format!("produce to {topic}-{partition}"), p.error_code));
        }
        Ok(p.base_offset)
    }
}

/// A request writing one record batch to each of `batches`' partitions, waiting for all
/// replicas.
fn produce_request(topic: &str, batches: impl IntoIterator<Item = (i32, Bytes)>, timeout: Duration) -> ProduceRequest {
    let mut t = TopicProduceData::default();
    t.name = TopicName(StrBytes::from_string(topic.to_string()));
    t.partition_data = batches
        .into_iter()
        .map(|(partition, batch)| {
            let mut p = PartitionProduceData::default();
            p.index = partition;
            p.records = Some(batch);
            p
        })
        .collect();
    let mut request = ProduceRequest::default();
    request.acks = -1;
    // How long the broker waits for its replicas.
    request.timeout_ms = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
    request.topic_data.push(t);
    request
}

/// How long a partition request other than a fetch is retried while its leader is
/// unavailable: the offsets a job starts from are looked up this way, so a broker that
/// cannot be reached stops it. A fetch has no limit, and a sink's writes have their
/// table's `delivery.timeout.ms`.
const RETRY_FOR: Duration = Duration::from_secs(30);

/// How often a fetch that keeps failing says so again.
const WARN_EVERY: Duration = Duration::from_secs(60);
/// How long a partition request waits before it is tried again.
const RETRY_BACKOFF: Duration = Duration::from_millis(200);

/// An error worth retrying: the partition's leader is not ready or has moved, or the
/// connection dropped.
#[derive(Debug)]
struct Retriable(anyhow::Error);

impl std::fmt::Display for Retriable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.0)
    }
}

impl std::error::Error for Retriable {}

impl Retriable {
    fn wrap(e: anyhow::Error) -> anyhow::Error {
        anyhow::Error::new(Retriable(e))
    }
}

/// Mark an error retriable when it was caused by an I/O failure on the connection.
fn retriable_if_io(e: anyhow::Error) -> anyhow::Error {
    if e.chain().any(|cause| cause.is::<std::io::Error>()) {
        Retriable::wrap(e)
    } else {
        e
    }
}

fn timed_out(message: String) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, message)
}

/// A partition-level error code as an error, retriable when the leader is the problem or
/// its replicas did not answer in time.
fn partition_error(what: String, code: i16) -> anyhow::Error {
    let e = anyhow!("{what}: {}", error_name(code));
    let leader = [
        kafka_protocol::ResponseError::LeaderNotAvailable.code(),
        kafka_protocol::ResponseError::NotLeaderOrFollower.code(),
        kafka_protocol::ResponseError::RequestTimedOut.code(),
    ];
    if leader.contains(&code) { Retriable::wrap(e) } else { e }
}

fn error_name(code: i16) -> String {
    match kafka_protocol::ResponseError::try_from_code(code) {
        Some(e) => format!("{e:?} ({code})"),
        None => "no error".into(),
    }
}

/// A partition-level error code of a fetch, retriable where Kafka's consumer fetches again.
fn fetch_error(what: String, code: i16) -> anyhow::Error {
    use kafka_protocol::ResponseError as E;
    let e = anyhow!("{what}: {}", error_name(code));
    let retriable = [
        E::LeaderNotAvailable,
        E::NotLeaderOrFollower,
        E::ReplicaNotAvailable,
        E::KafkaStorageError,
        E::FencedLeaderEpoch,
        E::UnknownLeaderEpoch,
        E::OffsetNotAvailable,
        E::UnknownTopicOrPartition,
        E::UnknownTopicId,
        E::InconsistentTopicId,
        E::UnknownServerError,
    ];
    if retriable.iter().any(|r| r.code() == code) {
        Retriable::wrap(e)
    } else {
        e
    }
}

/// Decode the record batches of a fetch response, as a read_committed consumer.
///
/// Control records and records before `from_offset` are skipped. Records of aborted
/// transactions are dropped: the broker lists each aborted transaction's producer and
/// first offset, and its records are dropped until that producer's abort marker, as
/// Kafka's own consumer does. A trailing partial batch is ignored.
#[cfg(test)]
fn decode_records(data: Bytes, from_offset: i64, aborted: Vec<(i64, i64)>) -> Result<Fetched> {
    FetchRecords::new(RawFetch {
        records: data,
        from_offset,
        aborted,
    })
    .decode_all()
}

pub(crate) fn decompress(compressed: &mut Bytes, compression: Compression) -> Result<Bytes> {
    let take = |b: &mut Bytes| Ok(b.copy_to_bytes(b.remaining()));
    match compression {
        Compression::None => take(compressed),
        Compression::Gzip => Gzip::decompress(compressed, take),
        Compression::Snappy => Snappy::decompress(compressed, take),
        Compression::Lz4 => {
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(compressed.as_ref())
                .read_to_end(&mut out)
                .context("decompress LZ4 batch")?;
            Ok(Bytes::from(out))
        }
        Compression::Zstd => {
            let mut out = Vec::new();
            let mut input: &[u8] = compressed.as_ref();
            while !input.is_empty() {
                let mut decoder = ruzstd::decoding::StreamingDecoder::new(&mut input)
                    .map_err(|e| anyhow!("decompress zstd batch: {e}"))?;
                decoder.read_to_end(&mut out).context("decompress zstd batch")?;
            }
            Ok(Bytes::from(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::records::{Record as KafkaRecord, RecordBatchEncoder, RecordEncodeOptions, TimestampType};
    use std::sync::Arc;

    /// Encode one batch of records with the given flags, starting at `offset`.
    fn batch(offset: i64, n: i64, producer_id: i64, transactional: bool, control: Option<u8>) -> Bytes {
        let records: Vec<KafkaRecord> = (0..n)
            .map(|i| KafkaRecord {
                transactional,
                control: control.is_some(),
                partition_leader_epoch: 0,
                producer_id,
                producer_epoch: 0,
                timestamp_type: TimestampType::Creation,
                offset: offset + i,
                // The encoder keeps records in one batch while offset - sequence is constant.
                sequence: (offset + i) as i32,
                timestamp: 0,
                // A control record's key is its version and type: 0 = ABORT, 1 = COMMIT.
                key: control.map(|t| Bytes::from(vec![0, 0, 0, t])),
                value: Some(Bytes::from(format!("v{}", offset + i))),
                headers: Default::default(),
                delete_horizon: false,
            })
            .collect();
        let mut buf = BytesMut::new();
        let options = RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        };
        RecordBatchEncoder::encode(&mut buf, records.iter(), &options).unwrap();
        buf.freeze()
    }

    fn join(batches: &[Bytes]) -> Bytes {
        Bytes::from(batches.concat())
    }

    #[test]
    fn only_connection_failures_and_leader_errors_are_retriable() {
        let io = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset)).context("send");
        assert!(retriable_if_io(io).is::<Retriable>());
        assert!(!retriable_if_io(anyhow!("Kafka response out of order")).is::<Retriable>());
        let not_leader = kafka_protocol::ResponseError::NotLeaderOrFollower.code();
        assert!(partition_error("fetch".into(), not_leader).is::<Retriable>());
        let timed_out = kafka_protocol::ResponseError::RequestTimedOut.code();
        assert!(partition_error("produce".into(), timed_out).is::<Retriable>());
        let unknown = kafka_protocol::ResponseError::UnknownTopicOrPartition.code();
        assert!(!partition_error("fetch".into(), unknown).is::<Retriable>());
    }

    #[test]
    fn a_fetch_of_only_a_marker_still_advances() {
        let data = join(&[batch(10, 1, 7, true, Some(1))]);
        let fetched = decode_records(data, 10, vec![]).unwrap();
        assert!(fetched.records.is_empty());
        assert_eq!(fetched.next_offset, Some(11));
    }

    #[test]
    fn aborted_transactions_are_dropped_and_committed_ones_kept() {
        let data = join(&[
            batch(0, 3, 7, true, None),    // producer 7, aborted
            batch(3, 2, 8, true, None),    // producer 8, committed
            batch(5, 1, 7, true, Some(0)), // ABORT marker for 7
            batch(6, 1, 8, true, Some(1)), // COMMIT marker for 8
            batch(7, 2, 7, true, None),    // producer 7 again, a new transaction that commits
            batch(9, 1, -1, false, None),  // plain record
        ]);
        let fetched = decode_records(data, 0, vec![(7, 0)]).unwrap();
        let offsets: Vec<i64> = fetched.records.iter().map(|r| r.offset).collect();
        assert_eq!(offsets, vec![3, 4, 7, 8, 9]);
        assert_eq!(fetched.next_offset, Some(10));
    }

    #[test]
    fn records_before_the_fetch_offset_and_partial_batches_are_skipped() {
        let whole = join(&[batch(0, 4, -1, false, None), batch(4, 2, -1, false, None)]);
        let partial = whole.slice(..whole.len() - 3);
        let fetched = decode_records(partial, 2, vec![]).unwrap();
        assert_eq!(fetched.records.iter().map(|r| r.offset).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(fetched.next_offset, Some(4));
    }

    struct NoHold;

    impl Unpacked for NoHold {
        fn hold(&self, _: usize) {}
        fn release(&self, _: usize) {}
    }

    fn unpacked(data: Bytes, from_offset: i64, aborted: Vec<(i64, i64)>) -> Vec<Record> {
        let mut records = FetchRecords::new(RawFetch {
            records: data,
            from_offset,
            aborted,
        });
        let mut out = Vec::new();
        while let Some(batch) = records.next_batch(&NoHold).unwrap() {
            out.extend(batch.records);
        }
        out
    }

    /// An aborted transaction's records are dropped across batches unpacked one at a time,
    /// and its abort marker lets a later transaction of the same producer through.
    #[test]
    fn aborted_state_carries_across_batches_unpacked_separately() {
        let data = join(&[
            batch(0, 2, 7, true, None),    // producer 7, aborted
            batch(2, 1, 7, true, Some(0)), // ABORT marker for 7 in a later batch
            batch(3, 2, 7, true, None),    // producer 7 again, a new transaction that commits
            batch(5, 1, 8, true, None),    // producer 8, committed
            batch(6, 1, 8, true, Some(1)), // COMMIT marker for 8
        ]);
        let mut decoder = FetchRecords::new(RawFetch {
            records: data,
            from_offset: 0,
            aborted: vec![(7, 0)],
        });
        let mut offsets = Vec::new();
        while let Some(decoded) = decoder.next_batch(&NoHold).unwrap() {
            offsets.extend(decoded.records.iter().map(|r| r.offset));
            assert_eq!(decoded.next_offset, decoder.next_offset());
        }
        assert_eq!(offsets, vec![3, 4, 5]);
        assert_eq!(decoder.next_offset(), Some(7));
    }

    /// The next offset is the batch header's end even when a compacted gap left missing
    /// records, and a fetch whose first batches end before the wanted offset keeps the
    /// wanted offset as its floor.
    #[test]
    fn next_offset_covers_compacted_gaps_and_never_goes_before_the_wanted_offset() {
        // A batch with records at 0 and 5 has last offset delta 5, so its end is 6.
        let gap = {
            let records: Vec<KafkaRecord> = [0i64, 5]
                .into_iter()
                .map(|offset| KafkaRecord {
                    transactional: false,
                    control: false,
                    partition_leader_epoch: 0,
                    producer_id: -1,
                    producer_epoch: -1,
                    timestamp_type: TimestampType::Creation,
                    offset,
                    sequence: offset as i32,
                    timestamp: 0,
                    key: None,
                    value: Some(Bytes::from(format!("v{offset}"))),
                    headers: Default::default(),
                    delete_horizon: false,
                })
                .collect();
            let mut buf = BytesMut::new();
            let options = RecordEncodeOptions {
                version: 2,
                compression: Compression::None,
            };
            RecordBatchEncoder::encode(&mut buf, records.iter(), &options).unwrap();
            buf.freeze()
        };
        let mut decoder = FetchRecords::new(RawFetch {
            records: gap,
            from_offset: 0,
            aborted: vec![],
        });
        let decoded = decoder.next_batch(&NoHold).unwrap().unwrap();
        assert_eq!(decoded.records.iter().map(|r| r.offset).collect::<Vec<_>>(), vec![0, 5]);
        assert_eq!(decoder.next_offset(), Some(6));

        // Batches ending before the wanted offset are skipped, and the later batch's end
        // is still the next offset.
        let data = join(&[
            batch(0, 4, -1, false, None),
            batch(4, 2, -1, false, None),
            batch(6, 1, -1, false, None),
        ]);
        let mut decoder = FetchRecords::new(RawFetch {
            records: data,
            from_offset: 5,
            aborted: vec![],
        });
        let mut offsets = Vec::new();
        while let Some(batch) = decoder.next_batch(&NoHold).unwrap() {
            offsets.extend(batch.records.iter().map(|r| r.offset));
        }
        assert_eq!(offsets, vec![5, 6]);
        assert_eq!(decoder.next_offset(), Some(7));
        // When only batches before the wanted offset arrive, the next offset stays at
        // the wanted offset rather than going backwards.
        let old = FetchRecords::new(RawFetch {
            records: join(&[batch(0, 4, -1, false, None)]),
            from_offset: 5,
            aborted: vec![],
        });
        let mut old = old;
        assert!(old.next_batch(&NoHold).unwrap().is_some());
        assert!(old.next_batch(&NoHold).unwrap().is_none());
        assert_eq!(old.next_offset(), Some(5));
    }

    /// A fetch carrying only control records advances past them and yields no data.
    #[test]
    fn a_fetch_with_only_control_records_yields_no_data_and_advances() {
        let data = join(&[batch(10, 1, 7, true, Some(1)), batch(11, 1, 8, true, Some(0))]);
        let recs = unpacked(data, 10, vec![]);
        assert!(recs.is_empty());
        let mut decoder = FetchRecords::new(RawFetch {
            records: join(&[batch(10, 1, 7, true, Some(1)), batch(11, 1, 8, true, Some(0))]),
            from_offset: 10,
            aborted: vec![],
        });
        assert!(decoder.next_batch(&NoHold).unwrap().unwrap().records.is_empty());
        assert!(decoder.next_batch(&NoHold).unwrap().unwrap().records.is_empty());
        assert_eq!(decoder.next_offset(), Some(12));
    }

    /// After a failure elsewhere, the broker that answered last is still asked first.
    #[tokio::test]
    async fn the_broker_that_answered_last_is_asked_first_after_a_failure() {
        let cluster = test_broker::FakeCluster::start(6, 1).await;
        let client = Client::new(&cluster.bootstrap());
        client.partitions("out", true).await.unwrap();
        for broker in 0..5 {
            cluster.stall_metadata(broker);
        }
        *client.answering.lock().await = Some(cluster.address(5));
        let avoid = BTreeSet::from([cluster.address(0)]);
        tokio::time::timeout(Duration::from_secs(5), client.refresh_leaders("out", &avoid))
            .await
            .expect("no silent broker is asked")
            .unwrap();
    }

    /// A partition with no leader is waited for, the lookup of it included.
    #[tokio::test]
    async fn a_fetch_waits_for_its_partition_to_have_a_leader() {
        let cluster = test_broker::FakeCluster::start(1, 1).await;
        cluster.set_leader(0, -1);
        cluster.answer_fetches_after(0);
        let client = std::sync::Arc::new(Client::new(&cluster.bootstrap()));
        let reading = client.clone();
        let fetch = tokio::spawn(async move { reading.fetch("out", 0, 0, 1024, Duration::from_millis(100)).await });
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert!(!fetch.is_finished());
        cluster.set_leader(0, 0);
        let fetched = tokio::time::timeout(Duration::from_secs(5), fetch).await;
        assert_eq!(fetched.unwrap().unwrap().unwrap().next_offset, Some(2));
    }

    /// A broker that answers no fetch for many minutes is waited for: each unanswered
    /// request's connection is closed, and the fetch carries on when the broker does.
    #[tokio::test]
    async fn a_fetch_keeps_trying_until_the_broker_answers() {
        let cluster = test_broker::FakeCluster::start(1, 1).await;
        let client = std::sync::Arc::new(Client::new(&cluster.bootstrap()));
        client.partitions("out", true).await.unwrap();
        let reading = client.clone();
        let fetch = tokio::spawn(async move { reading.fetch("out", 0, 0, 1024, Duration::from_millis(500)).await });
        for sent in 1..=12 {
            while cluster.fetches() < sent {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if sent == 12 {
                break;
            }
            if sent == 11 {
                cluster.answer_fetches_after(1);
            }
            tokio::time::pause();
            tokio::time::advance(REQUEST_TIMEOUT + Duration::from_secs(1)).await;
            tokio::time::resume();
            assert!(!fetch.is_finished(), "gave up after {sent} unanswered fetches");
        }
        tokio::time::pause();
        tokio::time::advance(REQUEST_TIMEOUT + Duration::from_secs(1)).await;
        tokio::time::resume();
        let fetched = fetch.await.unwrap().unwrap();
        let offsets: Vec<i64> = fetched.records.iter().map(|r| r.offset).collect();
        assert_eq!((offsets, fetched.next_offset), (vec![0, 1], Some(2)));
        assert!(cluster.closed_fetches() >= 11, "{}", cluster.closed_fetches());
    }

    /// Fetching again cannot put right an offset the partition no longer has.
    #[test]
    fn a_fetch_is_tried_again_for_the_errors_kafkas_consumer_tries_again_for() {
        use kafka_protocol::ResponseError as E;
        let retriable = |e: E| fetch_error("fetch".into(), e.code()).is::<Retriable>();
        assert!(retriable(E::NotLeaderOrFollower) && retriable(E::UnknownTopicOrPartition));
        assert!(!retriable(E::OffsetOutOfRange) && !retriable(E::TopicAuthorizationFailed));
        assert!(!retriable(E::CorruptMessage));
    }

    /// A broker that stalls for longer than one request waits costs a retry, not the job.
    #[tokio::test]
    async fn a_fetch_that_times_out_once_is_sent_again() {
        let cluster = test_broker::FakeCluster::start(1, 1).await;
        cluster.answer_fetches_after(1);
        let client = std::sync::Arc::new(Client::new(&cluster.bootstrap()));
        client.partitions("out", true).await.unwrap();
        let reading = client.clone();
        let fetch = tokio::spawn(async move { reading.fetch("out", 0, 0, 1024, Duration::from_millis(500)).await });
        while cluster.fetches() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // The first request's time runs out; the next is answered in real time.
        tokio::time::pause();
        tokio::time::advance(REQUEST_TIMEOUT + Duration::from_secs(1)).await;
        tokio::time::resume();
        let fetched = fetch.await.unwrap().unwrap();
        assert_eq!(cluster.fetches(), 2);
        let offsets: Vec<i64> = fetched.records.iter().map(|r| r.offset).collect();
        assert_eq!((offsets, fetched.next_offset), (vec![0, 1], Some(2)));
        let after = client
            .fetch("out", 0, 2, 1024, Duration::from_millis(500))
            .await
            .unwrap();
        assert!(after.records.is_empty(), "nothing is read twice");
    }

    #[tokio::test]
    async fn a_bootstrap_server_that_does_not_answer_is_waited_for_once() {
        let cluster = test_broker::FakeCluster::start(1, 1).await;
        // Reads a request and never answers it.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = silent.local_addr().unwrap();
        let (asked, mut requests) = tokio::sync::mpsc::unbounded_channel();
        let holding = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = silent.accept().await {
                stream.read_u8().await.unwrap();
                asked.send(()).unwrap();
                held.push(stream);
            }
        });
        let client = Arc::new(Client::new(&format!("{address},{}", cluster.bootstrap())));
        let asking = client.clone();
        let first = tokio::spawn(async move { asking.partitions("out", true).await });
        requests.recv().await.unwrap();
        // Only the wait for the silent server is skipped. A clock left paused also jumps
        // while the other server's answer is on its way, and times that out too.
        tokio::time::pause();
        tokio::time::advance(REQUEST_TIMEOUT).await;
        tokio::time::resume();
        assert_eq!(first.await.unwrap().unwrap(), 1);
        let again = tokio::time::timeout(Duration::from_secs(5), client.partitions("out", true));
        assert_eq!(again.await.expect("the silent server is not asked again").unwrap(), 1);
        holding.abort();
    }
}
