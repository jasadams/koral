//! A producer in the shape of Kafka's: a batch for each partition, one request to a broker
//! carrying a batch for each of its ready partitions, a backlog bounded in bytes, and its
//! own connections.
//!
//! Each connection has one request in flight and each partition one batch, so a resent
//! batch is never overtaken and no idempotent producer is needed for order.

use super::batch::{Batch, BatchBuilder, BatchCompressor, Compression, HEADER_BYTES, record_bytes};
use super::{Client, Connection, PRODUCE_VERSION, RETRY_BACKOFF, Retriable, partition_error, produce_request};
use anyhow::{Result, anyhow, bail};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;

/// The codec a writer uses when its table does not set `properties.compression.type`.
pub(crate) const DEFAULT_COMPRESSION: Compression = Compression::Zstd;

/// Kafka's producer settings of the same names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProducerConfig {
    /// The bytes a partition's batch is filled to.
    pub batch_size: usize,
    /// How long a batch that is not full waits for more records.
    pub linger: Duration,
    /// The batch bytes one request takes; a larger batch goes alone.
    pub max_request_size: usize,
    /// The batch bytes queued and in flight at which no more records are taken.
    pub buffer_memory: usize,
    /// How long after a batch is started it may still be unacknowledged.
    pub delivery_timeout: Duration,
    /// How long a request waits for the broker's answer before it is tried again.
    pub request_timeout: Duration,
    /// The codec each record batch is compressed with.
    pub compression: Compression,
}

impl Default for ProducerConfig {
    /// Kafka's defaults, except that a batch is 512 KiB (16 KiB in Kafka), a request 8 MiB
    /// (1 MiB), to hold a batch for each of several partitions, and batches use
    /// [`DEFAULT_COMPRESSION`] (Kafka's default is `none`).
    fn default() -> Self {
        ProducerConfig {
            batch_size: 512 * 1024,
            linger: Duration::from_millis(5),
            max_request_size: 8 * 1024 * 1024,
            buffer_memory: 32 * 1024 * 1024,
            delivery_timeout: Duration::from_secs(120),
            request_timeout: Duration::from_secs(30),
            compression: DEFAULT_COMPRESSION,
        }
    }
}

/// A closed batch and when it was started, from which its delivery time counts.
pub(crate) struct Queued {
    batch: Batch,
    started: Instant,
}

#[derive(Default)]
struct Partition {
    /// Batches waiting to be sent, oldest first: full ones, and one to be resent in front.
    closed: VecDeque<Queued>,
    /// The batch records are added to, and when it was started.
    open: Option<(BatchBuilder, Instant)>,
    /// When the batch of this partition that is in a request was started, and the broker
    /// that has it.
    in_flight: Option<(Instant, String)>,
    /// Not to be sent before this: its last try failed.
    retry_at: Option<Instant>,
    /// Why the oldest batch was last not written.
    failure: Option<String>,
}

impl Partition {
    fn has_batch(&self) -> bool {
        !self.closed.is_empty() || self.open.is_some()
    }

    /// When the oldest batch not yet acknowledged was started.
    fn oldest(&self) -> Option<Instant> {
        self.in_flight
            .as_ref()
            .map(|(started, _)| *started)
            .or_else(|| self.closed.front().map(|queued| queued.started))
            .or_else(|| self.open.as_ref().map(|(_, started)| *started))
    }

    /// The size of the batch that goes next.
    fn next_size(&self) -> usize {
        match self.closed.front() {
            Some(queued) => queued.batch.bytes.len(),
            None => self.open.as_ref().map_or(0, |(builder, _)| builder.size()),
        }
    }

    fn take_next(&mut self, compressor: &mut Option<BatchCompressor>) -> Result<Option<Queued>> {
        if let Some(queued) = self.closed.pop_front() {
            return Ok(Some(queued));
        }
        match self.open.take() {
            Some((builder, started)) => Ok(Some(Queued {
                batch: close_batch(builder, compressor)?,
                started,
            })),
            None => Ok(None),
        }
    }
}

#[derive(Default)]
struct Broker {
    /// `None` before the first request and after a failed one, and while a request has it.
    connection: Option<Connection>,
    in_flight: bool,
    /// The partition the next request starts from, so each has its turn.
    next: usize,
}

/// What a finished task brings back.
pub(crate) struct Done(Outcome);

enum Outcome {
    Sent {
        address: String,
        connection: Option<Connection>,
        batches: Vec<(usize, Queued)>,
        response: Result<ProduceResponse>,
    },
    Refreshed(Result<()>),
}

/// Writes records to one topic. The caller drives it: [`Self::append`], then
/// [`Self::send_ready`], then [`Self::next_event`] and [`Self::complete`].
pub(crate) struct Producer {
    client: Arc<Client>,
    topic: String,
    config: ProducerConfig,
    partitions: Vec<Partition>,
    /// By address.
    brokers: HashMap<String, Broker>,
    /// Requests and metadata refreshes under way; dropping the producer abandons them.
    tasks: JoinSet<Done>,
    refreshing: bool,
    /// Brokers whose last request got no answer: the leaders are asked of others first.
    unanswering: BTreeSet<String>,
    /// Why the last metadata request failed, if it did.
    metadata_failure: Option<String>,
    /// The bytes of the batches queued and in flight.
    buffered: usize,
    /// When a waiting batch next becomes ready by itself.
    wake: Option<Instant>,
    /// Compresses this writer's batches, reusing an encoder between them, if a codec is set.
    compressor: Option<BatchCompressor>,
}

/// Close a batch, compressing it when the writer has a codec.
fn close_batch(builder: BatchBuilder, compressor: &mut Option<BatchCompressor>) -> Result<Batch> {
    match compressor {
        Some(compressor) => builder.close_with(compressor),
        None => Ok(builder.close()),
    }
}

impl Producer {
    pub fn new(client: Arc<Client>, topic: String, partitions: i32, config: ProducerConfig) -> Self {
        Producer {
            client,
            topic,
            config,
            partitions: (0..partitions).map(|_| Partition::default()).collect(),
            brokers: HashMap::new(),
            tasks: JoinSet::new(),
            refreshing: false,
            unanswering: BTreeSet::new(),
            metadata_failure: None,
            buffered: 0,
            wake: None,
            compressor: BatchCompressor::new(config.compression),
        }
    }

    pub fn partitions(&self) -> i32 {
        self.partitions.len() as i32
    }

    pub fn config(&self) -> &ProducerConfig {
        &self.config
    }

    /// Nothing is queued or in flight: everything appended is acknowledged.
    pub fn is_empty(&self) -> bool {
        self.buffered == 0
    }

    /// Whether to take more records. One hand-over may cross the limit.
    pub fn has_room(&self) -> bool {
        self.buffered == 0 || self.buffered < self.config.buffer_memory
    }

    /// Whether a record goes into `partition`'s open batch without starting another.
    pub fn fits(&self, partition: i32, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) -> bool {
        let open = self.partitions[partition as usize].open.as_ref();
        open.is_none_or(|(open, _)| open.size() + open.record_bytes(timestamp, key, value) <= self.config.batch_size)
    }

    /// Add a record to its partition's batch, and return the bytes it takes.
    pub fn append(
        &mut self,
        partition: i32,
        timestamp: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<usize> {
        let alone = HEADER_BYTES + record_bytes(0, 0, key, value);
        for (option, limit) in [
            ("properties.max.request.size", self.config.max_request_size),
            ("properties.buffer.memory", self.config.buffer_memory),
        ] {
            if alone > limit {
                bail!("a record of {alone} bytes is larger than '{option}' ({limit} bytes)");
            }
        }
        let batch_size = self.config.batch_size;
        let fits = self.fits(partition, timestamp, key, value);
        let partition = &mut self.partitions[partition as usize];
        if !fits && let Some((full, started)) = partition.open.take() {
            let batch = close_batch(full, &mut self.compressor)?;
            partition.closed.push_back(Queued { batch, started });
        }
        let before = partition.open.as_ref().map_or(0, |(open, _)| open.size());
        let (open, _) = partition
            .open
            .get_or_insert_with(|| (BatchBuilder::new(batch_size), Instant::now()));
        let added = open.record_bytes(timestamp, key, value);
        open.append(timestamp, key, value);
        self.buffered += open.size() - before;
        Ok(added)
    }

    /// Send a request to every broker that is free and has a ready partition. A partition
    /// is ready when it has a full batch, one `linger.ms` old or one to resend; every one is
    /// when `flushing` or when the buffer is full. A request also takes the batches of the
    /// broker's other partitions, up to `max.request.size`.
    pub async fn send_ready(&mut self, flushing: bool) -> Result<()> {
        let now = Instant::now();
        self.wake = None;
        let mut by_broker: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        let mut unknown = false;
        for index in 0..self.partitions.len() {
            self.expire(index, now).await?;
            let partition = &self.partitions[index];
            if partition.in_flight.is_some() || !partition.has_batch() {
                continue;
            }
            if let Some(at) = partition.retry_at.filter(|at| now < *at) {
                self.wake_at(at);
                continue;
            }
            // A partition that failed is sent again once the leaders have been asked for,
            // so that it goes to a new leader rather than the one it failed at. The
            // answer wakes the writer.
            if partition.failure.is_some() && self.refreshing {
                continue;
            }
            match self.client.cached_leader(&self.topic, index as i32).await {
                Some(address) => by_broker.entry(address).or_default().push(index),
                None => {
                    self.partitions[index]
                        .failure
                        .get_or_insert_with(|| "it has no leader".to_string());
                    self.back_off(index, now);
                    unknown = true;
                }
            }
        }
        if unknown {
            self.refresh();
        }
        let exhausted = self.buffered >= self.config.buffer_memory;
        for (address, group) in by_broker {
            let broker = self.brokers.entry(address.clone()).or_default();
            if broker.in_flight {
                continue;
            }
            let linger = self.config.linger;
            // When a partition's batch is old enough; `None` if that is beyond the clock.
            let due = |i: &usize| {
                let (_, started) = self.partitions[*i].open.as_ref()?;
                started.checked_add(linger)
            };
            let ready = flushing
                || exhausted
                || group.iter().any(|i| {
                    let p = &self.partitions[*i];
                    !p.closed.is_empty()
                        || p.next_size() >= self.config.batch_size
                        || due(i).is_some_and(|at| at <= now)
                });
            if !ready {
                if let Some(at) = group.iter().filter_map(due).min() {
                    self.wake_at(at);
                }
                continue;
            }
            let start = group.partition_point(|index| *index < broker.next);
            let mut batches: Vec<(usize, Queued)> = Vec::new();
            let mut size = 0;
            for turn in 0..group.len() {
                let index = group[(start + turn) % group.len()];
                let partition = &mut self.partitions[index];
                if !batches.is_empty() && size + partition.next_size() > self.config.max_request_size {
                    break;
                }
                let Some(queued) = partition.take_next(&mut self.compressor)? else {
                    continue;
                };
                partition.in_flight = Some((queued.started, address.clone()));
                partition.retry_at = None;
                size += queued.batch.bytes.len();
                broker.next = index + 1;
                batches.push((index, queued));
            }
            broker.in_flight = true;
            tracing::trace!(
                topic = self.topic,
                broker = address,
                partitions = batches.len(),
                bytes = size,
                uncompressed = batches.iter().map(|(_, q)| q.batch.uncompressed).sum::<usize>(),
                "produce"
            );
            let request = produce_request(
                &self.topic,
                batches
                    .iter()
                    .map(|(index, queued)| (*index as i32, queued.batch.bytes.clone())),
                self.config.request_timeout,
            );
            let connection = broker.connection.take();
            self.tasks
                .spawn(send(address, connection, request, batches, self.config.request_timeout));
        }
        Ok(())
    }

    fn wake_at(&mut self, at: Instant) {
        self.wake = Some(self.wake.map_or(at, |wake| wake.min(at)));
    }

    /// Fail if the partition's oldest batch has had its time, sent or not, and otherwise
    /// wake when it will have.
    async fn expire(&mut self, index: usize, now: Instant) -> Result<()> {
        let partition = &self.partitions[index];
        let Some(expiry) = partition
            .oldest()
            .and_then(|started| started.checked_add(self.config.delivery_timeout))
        else {
            return Ok(());
        };
        if now < expiry {
            self.wake_at(expiry);
            return Ok(());
        }
        let mut reason = String::new();
        if let Some((_, address)) = &partition.in_flight {
            reason += &format!("; {address} has not answered");
        } else if let Some(address) = self.client.cached_leader(&self.topic, index as i32).await {
            reason += &format!("; its leader is {address}");
        }
        if let Some(failure) = partition.failure.as_ref().or(self.metadata_failure.as_ref()) {
            reason += &format!("; last failure: {failure}");
        }
        bail!(
            "produce to {}-{index}: not written within 'properties.delivery.timeout.ms' ({} ms) of its batch \
             being started{reason}",
            self.topic,
            self.config.delivery_timeout.as_millis()
        )
    }

    /// Try a partition again, after a wait.
    fn back_off(&mut self, index: usize, now: Instant) {
        let at = now + RETRY_BACKOFF;
        self.partitions[index].retry_at = Some(at);
        self.wake_at(at);
    }

    /// Ask for the topic's leaders again, unless that is already under way.
    fn refresh(&mut self) {
        if !self.refreshing {
            self.refreshing = true;
            let (client, topic) = (self.client.clone(), self.topic.clone());
            let avoid = self.unanswering.clone();
            self.tasks
                .spawn(async move { Done(Outcome::Refreshed(client.refresh_leaders(&topic, &avoid).await)) });
        }
    }

    /// Wait for a task to finish (`Some`) or for a batch to become ready (`None`); with
    /// neither to come, for ever. Cancelling the wait loses nothing.
    pub async fn next_event(&mut self) -> Option<std::result::Result<Done, JoinError>> {
        let wake = self.wake;
        tokio::select! {
            Some(done) = self.tasks.join_next() => Some(done),
            _ = async { tokio::time::sleep_until(wake.expect("checked")).await }, if wake.is_some() => None,
            else => std::future::pending().await,
        }
    }

    /// Take in what [`Self::next_event`] returned. An error is final: the records it
    /// concerns, and any other still unacknowledged, may not have been written.
    pub fn complete(&mut self, event: Option<std::result::Result<Done, JoinError>>) -> Result<()> {
        let Some(done) = event else {
            return Ok(());
        };
        let Done(outcome) = done.map_err(|e| anyhow!("a send task failed: {e}"))?;
        match outcome {
            Outcome::Refreshed(result) => {
                self.refreshing = false;
                // The partitions still without a leader ask again, until they give up.
                self.metadata_failure = result.err().map(|e| format!("{e:#}"));
                if let Some(failure) = &self.metadata_failure {
                    tracing::debug!(topic = self.topic, "metadata: {failure}");
                }
            }
            Outcome::Sent {
                address,
                connection,
                batches,
                response,
            } => {
                if let Some(broker) = self.brokers.get_mut(&address) {
                    broker.connection = connection;
                    broker.in_flight = false;
                }
                let now = Instant::now();
                match response {
                    Ok(response) => {
                        self.unanswering.remove(&address);
                        let answered = response.responses.first().map(|t| &t.partition_responses);
                        for (index, queued) in batches {
                            let code = answered
                                .and_then(|a| a.iter().find(|p| p.index == index as i32))
                                .ok_or_else(|| anyhow!("produce to {}-{index}: no answer", self.topic))?
                                .error_code;
                            if code == 0 {
                                self.buffered -= queued.batch.uncompressed;
                                let partition = &mut self.partitions[index];
                                partition.in_flight = None;
                                partition.failure = None;
                            } else {
                                let e = partition_error(format!("produce to {}-{index}", self.topic), code);
                                self.retry(index, queued, now, e)?;
                            }
                        }
                    }
                    Err(e) => {
                        // One error for the request: each of its partitions gets it.
                        let retriable = e.is::<Retriable>();
                        if !retriable {
                            bail!("produce to {} at {address}: {e:#}", self.topic);
                        }
                        self.unanswering.insert(address.clone());
                        for (index, queued) in batches {
                            let e = anyhow!("produce to {}-{index} at {address}: {e:#}", self.topic);
                            self.retry(index, queued, now, Retriable::wrap(e))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Put a batch that was not written back in front of its partition's, or fail.
    fn retry(&mut self, index: usize, queued: Queued, now: Instant, error: anyhow::Error) -> Result<()> {
        if !error.is::<Retriable>() {
            return Err(error);
        }
        tracing::debug!(topic = self.topic, partition = index, "retrying: {error:#}");
        let partition = &mut self.partitions[index];
        partition.closed.push_front(queued);
        partition.in_flight = None;
        partition.failure = Some(format!("{error:#}"));
        self.back_off(index, now);
        // The answer replaces the leaders that have moved. What is known stays meanwhile:
        // the client's other users have had no failure to wait for.
        self.refresh();
        Ok(())
    }

    /// Drop every batch and request: after an error, nothing more is sent.
    pub fn abandon(&mut self) {
        self.tasks.abort_all();
        for partition in &mut self.partitions {
            *partition = Partition::default();
        }
        self.buffered = 0;
        self.wake = None;
    }
}

/// One produce request on a connection of the producer's own, opened here if it has none.
/// The connection comes back only if the request was answered.
async fn send(
    address: String,
    connection: Option<Connection>,
    request: ProduceRequest,
    batches: Vec<(usize, Queued)>,
    timeout: Duration,
) -> Done {
    let open = match connection {
        Some(connection) => Ok(connection),
        None => Connection::open(&address).await,
    };
    let (connection, response) = match open {
        Ok(mut connection) => match connection.send(PRODUCE_VERSION, &request, timeout).await {
            Ok(response) => (Some(connection), Ok(response)),
            Err(e) => (None, Err(super::retriable_if_io(e))),
        },
        Err(e) => (None, Err(super::retriable_if_io(e))),
    };
    Done(Outcome::Sent {
        address,
        connection,
        batches,
        response,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kafka::test_broker::FakeCluster;

    /// A producer of one partition with half a second to deliver a batch.
    async fn producer(cluster: &FakeCluster) -> Producer {
        let client = Arc::new(Client::new(&cluster.bootstrap()));
        let config = ProducerConfig {
            delivery_timeout: Duration::from_millis(500),
            ..ProducerConfig::default()
        };
        Producer::new(client, "out".into(), 1, config)
    }

    /// Drive the producer until it fails.
    async fn failure(mut producer: Producer) -> String {
        let driving = async {
            loop {
                producer.send_ready(true).await?;
                let event = producer.next_event().await;
                producer.complete(event)?;
            }
        };
        let result: Result<()> = tokio::time::timeout(Duration::from_secs(10), driving)
            .await
            .expect("the producer gives up");
        format!("{:#}", result.unwrap_err())
    }

    /// A batch is retried for so long and no longer, and the error says why.
    #[tokio::test]
    async fn a_batch_that_cannot_be_written_gives_up() {
        let mut cluster = FakeCluster::start(1, 1).await;
        let mut producer = producer(&cluster).await;
        producer.client.partitions("out", true).await.unwrap();
        let started = Instant::now();
        producer.append(0, 0, None, Some(b"v")).unwrap();
        let refusing = async {
            loop {
                cluster.call().await.fail(&[(0, 6)]);
            }
        };
        let error = tokio::select! {
            error = failure(producer) => error,
            () = refusing => unreachable!(),
        };
        assert!(error.contains("NotLeaderOrFollower"), "{error}");
        assert!(error.contains("properties.delivery.timeout.ms"), "{error}");
        assert!(started.elapsed() >= Duration::from_millis(500));
    }

    /// The time counts for a batch that has never been sent too.
    #[tokio::test]
    async fn a_batch_never_sent_expires() {
        let cluster = FakeCluster::start(1, 1).await;
        cluster.set_leader(0, -1);
        let mut producer = producer(&cluster).await;
        producer.append(0, 0, None, Some(b"v")).unwrap();
        let error = failure(producer).await;
        assert!(error.contains("produce to out-0"), "{error}");
        assert!(error.contains("properties.delivery.timeout.ms"), "{error}");
        assert!(error.contains("no leader"), "{error}");
    }

    /// A batch that expires while it waits behind other partitions of a broker that does
    /// not answer names that broker.
    #[tokio::test]
    async fn an_error_for_a_batch_never_sent_names_its_leader() {
        let mut cluster = FakeCluster::start(1, 2).await;
        let mut producer = producer(&cluster).await;
        producer.config.delivery_timeout = Duration::from_millis(1500);
        producer.partitions = (0..2).map(|_| Partition::default()).collect();
        producer.config.max_request_size = 100;
        producer.config.compression = Compression::None;
        producer.client.partitions("out", true).await.unwrap();
        // Partition 1 is older, and partition 0 takes the request.
        producer.append(1, 0, None, Some(b"v")).unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
        producer.append(0, 0, None, Some(b"v")).unwrap();
        let holding = async { (cluster.call().await, std::future::pending::<()>().await) };
        let error = tokio::select! {
            error = failure(producer) => error,
            _ = holding => unreachable!(),
        };
        assert!(error.contains("produce to out-1"), "{error}");
        assert!(error.contains(&cluster.bootstrap()), "{error}");
    }

    /// When the cluster goes away, the error that stops the job says what failed.
    #[tokio::test]
    async fn giving_up_on_a_cluster_that_is_gone_says_why() {
        let cluster = FakeCluster::start(1, 1).await;
        let mut producer = producer(&cluster).await;
        producer.client.partitions("out", true).await.unwrap();
        drop(cluster);
        producer.append(0, 0, None, Some(b"v")).unwrap();
        let error = failure(producer).await;
        assert!(error.contains("produce to out") && error.contains("connect"), "{error}");
    }
}
