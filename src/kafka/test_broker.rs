//! A scripted Kafka cluster for the producer's tests: real connections and the real wire
//! protocol, with the test deciding when and how each produce request is answered. It
//! serves what a producer asks for, `Metadata` and `Produce`, answers `ListOffsets`, and
//! takes a `Fetch`, which it answers only when the test says so.

use super::decompress;
use crate::kafka::batch::{BatchBuilder, BatchCompressor};
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

struct State {
    ports: Vec<u16>,
    /// Each partition's leader, as metadata answers it.
    leaders: Mutex<Vec<i32>>,
    /// Brokers that answer no metadata request.
    stalled: Mutex<Vec<usize>>,
    /// Topics metadata reports as unknown.
    unknown_topics: Mutex<Vec<String>>,
    connections: std::sync::atomic::AtomicUsize,
    /// How many more fetches go unanswered.
    silent_fetches: std::sync::atomic::AtomicUsize,
    /// How many fetches are answered before the rest go unanswered.
    answered_fetches: std::sync::atomic::AtomicUsize,
    /// The error that answers a fetch for what follows the records; 0 for none.
    end_error: std::sync::atomic::AtomicI16,
    /// The fetches received.
    fetches: std::sync::atomic::AtomicUsize,
    /// The connections of unanswered fetches that the client has closed.
    closed: std::sync::atomic::AtomicUsize,
    /// Scripted fetch responses, one popped per fetch when set.
    scripted: Mutex<Option<VecDeque<FakeFetch>>>,
    /// What the last ListOffsets latest answer is, when scripted.
    latest: Mutex<Option<i64>>,
    /// The fetch requests received: `(max_bytes, partition_max_bytes, fetch_offset)`.
    requests: Mutex<Vec<(i32, i32, i64)>>,
    calls: mpsc::UnboundedSender<Call>,
}

/// One scripted fetch response: raw record batches and the aborted transactions listed.
#[derive(Debug, Clone)]
pub(crate) struct FakeFetch {
    pub records: Bytes,
    pub aborted: Vec<(i64, i64)>,
}

/// The requests [`FakeCluster::serve_all`] answered: the partitions each carried.
type Served = Arc<Mutex<Vec<Vec<Sent>>>>;

pub(crate) struct FakeCluster {
    state: Arc<State>,
    calls: mpsc::UnboundedReceiver<Call>,
    accepting: Vec<tokio::task::JoinHandle<()>>,
}

/// One partition's records in a produce request.
#[derive(Debug, Clone)]
pub(crate) struct Sent {
    pub partition: i32,
    /// The bytes of the partition's record batches.
    pub bytes: usize,
    /// The codec bits of the record batch's attributes (0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd).
    pub codec: u8,
    pub records: Vec<Record>,
}

impl Sent {
    /// The records' values as text; `None` is a record without a value.
    pub fn values(&self) -> Vec<Option<String>> {
        self.records
            .iter()
            .map(|r| r.value.as_ref().map(|v| String::from_utf8_lossy(v).into_owned()))
            .collect()
    }
}

/// A produce request waiting for the test's answer. Its connection reads nothing more
/// until then. Dropping it closes the connection.
pub(crate) struct Call {
    /// The broker that received it.
    pub broker: usize,
    /// Which of the cluster's connections it came on.
    pub connection: usize,
    pub partitions: Vec<Sent>,
    /// The request's own timeout field.
    pub timeout_ms: i32,
    /// The error code to answer each listed partition with; the others succeed.
    reply: oneshot::Sender<Vec<(i32, i16)>>,
}

impl Call {
    pub fn partition_ids(&self) -> Vec<i32> {
        let mut ids: Vec<i32> = self.partitions.iter().map(|p| p.partition).collect();
        ids.sort();
        ids
    }

    pub fn partition(&self, partition: i32) -> &Sent {
        self.partitions
            .iter()
            .find(|p| p.partition == partition)
            .unwrap_or_else(|| panic!("no partition {partition} in {:?}", self.partition_ids()))
    }

    pub fn records(&self) -> usize {
        self.partitions.iter().map(|p| p.records.len()).sum()
    }

    pub fn ack(self) {
        self.fail(&[]);
    }

    pub fn fail(self, errors: &[(i32, i16)]) {
        let _ = self.reply.send(errors.to_vec());
    }

    /// Close the connection without answering.
    pub fn disconnect(self) {}
}

impl FakeCluster {
    /// `brokers` brokers leading `partitions` partitions in turn.
    pub async fn start(brokers: usize, partitions: i32) -> FakeCluster {
        let mut listeners = Vec::new();
        for _ in 0..brokers {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let (sender, calls) = mpsc::unbounded_channel();
        let state = Arc::new(State {
            ports: listeners.iter().map(|l| l.local_addr().unwrap().port()).collect(),
            leaders: Mutex::new((0..partitions).map(|p| p % brokers as i32).collect()),
            stalled: Default::default(),
            unknown_topics: Mutex::new(Vec::new()),
            connections: Default::default(),
            silent_fetches: usize::MAX.into(),
            answered_fetches: usize::MAX.into(),
            end_error: Default::default(),
            fetches: Default::default(),
            closed: Default::default(),
            scripted: Mutex::new(None),
            latest: Mutex::new(None),
            requests: Mutex::new(Vec::new()),
            calls: sender,
        });
        let accepting = listeners
            .into_iter()
            .enumerate()
            .map(|(broker, listener)| {
                let state = state.clone();
                tokio::spawn(async move {
                    // Dropped with this task, so stopping the cluster closes its
                    // connections too.
                    let mut serving = tokio::task::JoinSet::new();
                    while let Ok((stream, _)) = listener.accept().await {
                        serving.spawn(serve(state.clone(), broker, stream));
                    }
                })
            })
            .collect();
        FakeCluster {
            state,
            calls,
            accepting,
        }
    }

    pub fn bootstrap(&self) -> String {
        self.address(0)
    }

    /// The address the cluster advertises for `broker`.
    pub fn address(&self, broker: usize) -> String {
        format!("127.0.0.1:{}", self.state.ports[broker])
    }

    /// How many connections with an unanswered fetch the client has closed.
    pub fn closed_fetches(&self) -> usize {
        self.state.closed.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Leave the next `silent` fetches unanswered and answer the ones after: each partition
    /// holds two records, "0" and "1".
    pub fn answer_fetches_after(&self, silent: usize) {
        self.state
            .silent_fetches
            .store(silent, std::sync::atomic::Ordering::Relaxed);
    }

    /// Answer the next `answered` fetches and none after them.
    pub fn leave_fetches_unanswered_after(&self, answered: usize) {
        self.state
            .answered_fetches
            .store(answered, std::sync::atomic::Ordering::Relaxed);
    }

    /// Answer fetches for what follows the two records with `code`.
    pub fn fail_fetches_past_the_records(&self, code: i16) {
        self.state.end_error.store(code, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many fetches have arrived.
    pub fn fetches(&self) -> usize {
        self.state.fetches.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Serve the given fetches in order, one per fetch request, and answer ListOffsets
    /// latest with `latest`. Existing fetch tests leave this unset.
    pub fn script(&self, fetches: Vec<FakeFetch>, latest: i64) {
        *self.state.scripted.lock().unwrap() = Some(fetches.into());
        *self.state.latest.lock().unwrap() = Some(latest);
    }

    /// The fetch requests received, in order: `(max_bytes, partition_max_bytes, fetch_offset)`.
    pub fn fetch_requests(&self) -> Vec<(i32, i32, i64)> {
        self.state.requests.lock().unwrap().clone()
    }

    pub fn set_leader(&self, partition: i32, broker: i32) {
        self.state.leaders.lock().unwrap()[partition as usize] = broker;
    }

    /// Metadata reports `topic` as unknown, so a source waits for it to exist.
    pub fn unknown_topic(&self, topic: &str) {
        self.state.unknown_topics.lock().unwrap().push(topic.to_string());
    }

    /// From now on `broker` takes metadata requests and never answers them.
    pub fn stall_metadata(&self, broker: usize) {
        self.state.stalled.lock().unwrap().push(broker);
    }

    /// The next produce request; panics if none arrives.
    pub async fn call(&mut self) -> Call {
        tokio::time::timeout(Duration::from_secs(10), self.calls.recv())
            .await
            .expect("no produce request arrived")
            .expect("the cluster stopped")
    }

    /// Panics if a produce request arrives within `wait`.
    pub async fn quiet(&mut self, wait: Duration) {
        if let Ok(Some(call)) = tokio::time::timeout(wait, self.calls.recv()).await {
            panic!(
                "a produce request arrived for partitions {:?} with {} records",
                call.partition_ids(),
                call.records()
            );
        }
    }

    /// Answer every request from now on with success, collecting what each carried.
    pub fn serve_all(mut self) -> (Served, tokio::task::JoinHandle<()>) {
        let seen: Served = Arc::default();
        let log = seen.clone();
        let task = tokio::spawn(async move {
            while let Some(call) = self.calls.recv().await {
                log.lock().unwrap().push(call.partitions.clone());
                call.ack();
            }
        });
        (seen, task)
    }
}

impl Drop for FakeCluster {
    fn drop(&mut self) {
        for task in &self.accepting {
            task.abort();
        }
    }
}

async fn serve(state: Arc<State>, broker: usize, mut stream: TcpStream) {
    let connection = state.connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    loop {
        let Ok(len) = stream.read_i32().await else { return };
        let mut body = vec![0u8; len as usize];
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        let key = i16::from_be_bytes([body[0], body[1]]);
        let version = i16::from_be_bytes([body[2], body[3]]);
        let mut body = Bytes::from(body);
        let stalled = key == MetadataRequest::KEY && state.stalled.lock().unwrap().contains(&broker);
        let response = if stalled {
            while stream.read_u8().await.is_ok() {}
            return;
        } else if key == MetadataRequest::KEY {
            let header = RequestHeader::decode(&mut body, MetadataRequest::header_version(version)).unwrap();
            let request = MetadataRequest::decode(&mut body, version).unwrap();
            let response = metadata(&state, &request);
            encode(header.correlation_id, version, &response)
        } else if key == FetchRequest::KEY {
            use std::sync::atomic::Ordering::Relaxed;
            state.fetches.fetch_add(1, Relaxed);
            let silent = state
                .silent_fetches
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                .is_ok();
            let done = state
                .answered_fetches
                .fetch_update(Relaxed, Relaxed, |n| n.checked_sub(1))
                .is_err();
            if silent || done {
                // Never answered: read on until the client closes the connection.
                while stream.read_u8().await.is_ok() {}
                state.closed.fetch_add(1, Relaxed);
                return;
            }
            let header = RequestHeader::decode(&mut body, FetchRequest::header_version(version)).unwrap();
            let request = FetchRequest::decode(&mut body, version).unwrap();
            let asked = &request.topics[0].partitions[0];
            state
                .requests
                .lock()
                .unwrap()
                .push((request.max_bytes, asked.partition_max_bytes, asked.fetch_offset));
            let mut response = fetched(&state, &request);
            let data = &mut response.responses[0].partitions[0];
            if data.records.is_none() {
                data.error_code = state.end_error.load(Relaxed);
                // As a broker does with nothing to send.
                if data.error_code == 0 {
                    tokio::time::sleep(Duration::from_millis(request.max_wait_ms as u64)).await;
                }
            }
            encode(header.correlation_id, version, &response)
        } else if key == ListOffsetsRequest::KEY {
            let header = RequestHeader::decode(&mut body, ListOffsetsRequest::header_version(version)).unwrap();
            let request = ListOffsetsRequest::decode(&mut body, version).unwrap();
            encode(header.correlation_id, version, &offsets(&state, &request))
        } else {
            assert_eq!(key, ProduceRequest::KEY, "no other request is served");
            let header = RequestHeader::decode(&mut body, ProduceRequest::header_version(version)).unwrap();
            let request = ProduceRequest::decode(&mut body, version).unwrap();
            assert_eq!(request.acks, -1);
            let topic = &request.topic_data[0];
            let partitions: Vec<Sent> = topic
                .partition_data
                .iter()
                .map(|p| {
                    let mut data = p.records.clone().unwrap();
                    let bytes = data.len();
                    let codec = (i16::from_be_bytes([data[21], data[22]]) & 7) as u8;
                    let set = RecordBatchDecoder::decode_with_custom_compression(&mut data, Some(decompress))
                        .expect("a readable record batch");
                    assert!(data.is_empty(), "one batch for each partition");
                    Sent {
                        partition: p.index,
                        bytes,
                        codec,
                        records: set.records,
                    }
                })
                .collect();
            let (reply, answer) = oneshot::channel();
            let call = Call {
                broker,
                connection,
                partitions: partitions.clone(),
                timeout_ms: request.timeout_ms,
                reply,
            };
            if state.calls.send(call).is_err() {
                return;
            }
            let Ok(errors) = answer.await else { return };
            let mut t = TopicProduceResponse::default();
            t.name = topic.name.clone();
            t.partition_responses = partitions
                .iter()
                .map(|p| {
                    let mut r = PartitionProduceResponse::default();
                    r.index = p.partition;
                    r.error_code = errors.iter().find(|(e, _)| *e == p.partition).map_or(0, |e| e.1);
                    r
                })
                .collect();
            let mut response = ProduceResponse::default();
            response.responses.push(t);
            encode(header.correlation_id, version, &response)
        };
        if stream.write_i32(response.len() as i32).await.is_err() || stream.write_all(&response).await.is_err() {
            return;
        }
    }
}

fn metadata(state: &State, request: &MetadataRequest) -> MetadataResponse {
    let mut response = MetadataResponse::default();
    for (node, port) in state.ports.iter().enumerate() {
        let mut b = MetadataResponseBroker::default();
        b.node_id = BrokerId(node as i32);
        b.host = StrBytes::from_static_str("127.0.0.1");
        b.port = *port as i32;
        response.brokers.push(b);
    }
    let mut t = MetadataResponseTopic::default();
    let requested = request.topics.as_ref().unwrap()[0].name.clone();
    t.name = requested.clone();
    if requested.is_some_and(|name| {
        state
            .unknown_topics
            .lock()
            .unwrap()
            .iter()
            .any(|topic| topic == name.0.as_str())
    }) {
        t.error_code = kafka_protocol::ResponseError::UnknownTopicOrPartition.code();
    }
    for (p, leader) in state.leaders.lock().unwrap().iter().enumerate() {
        let mut m = MetadataResponsePartition::default();
        m.partition_index = p as i32;
        m.leader_id = BrokerId(*leader);
        t.partitions.push(m);
    }
    response.topics.push(t);
    response
}

/// Two records at offsets 0 and 1, for a fetch from the start of them, or the next
/// scripted fetch response when [`FakeCluster::script`] set one.
fn fetched(state: &State, request: &FetchRequest) -> FetchResponse {
    let asked = &request.topics[0];
    let mut data = PartitionData::default();
    data.partition_index = asked.partitions[0].partition;
    let latest = state.latest.lock().unwrap().unwrap_or(2);
    data.high_watermark = latest;
    data.last_stable_offset = latest;
    let mut scripted = state.scripted.lock().unwrap();
    if let Some(queue) = scripted.as_mut() {
        if let Some(fetch) = queue.pop_front() {
            data.records = Some(fetch.records);
            if !fetch.aborted.is_empty() {
                data.aborted_transactions = Some(
                    fetch
                        .aborted
                        .iter()
                        .map(|(producer_id, first_offset)| {
                            let mut a = kafka_protocol::messages::fetch_response::AbortedTransaction::default();
                            a.producer_id = ProducerId(*producer_id);
                            a.first_offset = *first_offset;
                            a
                        })
                        .collect(),
                );
            }
        }
    } else if asked.partitions[0].fetch_offset == 0 {
        let mut batch = BatchBuilder::new(usize::MAX);
        batch.append(0, None, Some(br#"{"k":"0"}"#));
        batch.append(0, None, Some(br#"{"k":"1"}"#));
        data.records = Some(batch.close().bytes);
    }
    let mut topic = FetchableTopicResponse::default();
    topic.topic = asked.topic.clone();
    topic.partitions.push(data);
    let mut response = FetchResponse::default();
    response.responses.push(topic);
    response
}

/// The partition's records run from offset 0 to offset 2 (or the scripted latest).
fn offsets(state: &State, request: &ListOffsetsRequest) -> ListOffsetsResponse {
    let asked = &request.topics[0];
    let mut partition = ListOffsetsPartitionResponse::default();
    partition.partition_index = asked.partitions[0].partition_index;
    let latest = state.latest.lock().unwrap().unwrap_or(2);
    partition.offset = if asked.partitions[0].timestamp == -2 { 0 } else { latest };
    let mut topic = ListOffsetsTopicResponse::default();
    topic.name = asked.name.clone();
    topic.partitions.push(partition);
    let mut response = ListOffsetsResponse::default();
    response.topics.push(topic);
    response
}

fn encode<T: Encodable + HeaderVersion>(correlation: i32, version: i16, response: &T) -> BytesMut {
    let mut header = ResponseHeader::default();
    header.correlation_id = correlation;
    let mut out = BytesMut::new();
    header.encode(&mut out, T::header_version(version)).unwrap();
    response.encode(&mut out, version).unwrap();
    out
}

/// One compressed or uncompressed record batch from `values`, with offsets from
/// `base_offset`; a repeated value shrinks well under compression.
pub(crate) fn fake_batch(base_offset: i64, values: &[String], compression: Compression) -> Bytes {
    let mut batch = BatchBuilder::new(usize::MAX);
    for value in values {
        batch.append(0, None, Some(value.as_bytes()));
    }
    let bytes = match BatchCompressor::new(compression) {
        Some(mut compressor) => batch.close_with(&mut compressor).unwrap().bytes,
        None => batch.close().bytes,
    };
    if base_offset == 0 {
        return bytes;
    }
    let mut patched = bytes.to_vec();
    patched[..8].copy_from_slice(&base_offset.to_be_bytes());
    Bytes::from(patched)
}

/// A transactional data batch with offsets `first_offset + i`, for `producer_id`.
pub(crate) fn transactional_batch_at(first_offset: i64, values: &[String], producer_id: i64) -> Bytes {
    let records: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, value)| kafka_protocol::records::Record {
            transactional: true,
            control: false,
            partition_leader_epoch: 0,
            producer_id,
            producer_epoch: 0,
            timestamp_type: TimestampType::Creation,
            offset: first_offset + i as i64,
            sequence: (first_offset + i as i64) as i32,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from(value.clone())),
            headers: Default::default(),
            delete_horizon: false,
        })
        .collect();
    encoded(&records)
}

fn encoded(records: &[kafka_protocol::records::Record]) -> Bytes {
    let mut buf = BytesMut::new();
    let options = RecordEncodeOptions {
        version: 2,
        compression: Compression::None,
    };
    RecordBatchEncoder::encode(&mut buf, records.iter(), &options).unwrap();
    buf.freeze()
}

/// A plain record batch whose `values` have offsets `first_offset + i`.
pub(crate) fn batch_at(first_offset: i64, values: &[String]) -> Bytes {
    let records: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(i, value)| kafka_protocol::records::Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: first_offset + i as i64,
            sequence: (first_offset + i as i64) as i32,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from(value.clone())),
            headers: Default::default(),
            delete_horizon: false,
        })
        .collect();
    encoded(&records)
}

/// A one-record control batch at `offset`: an ABORT marker when `abort` is true, otherwise a
/// COMMIT marker, for `producer_id`.
pub(crate) fn control_at(offset: i64, producer_id: i64, abort: bool) -> Bytes {
    let record = kafka_protocol::records::Record {
        transactional: true,
        control: true,
        partition_leader_epoch: 0,
        producer_id,
        producer_epoch: 0,
        timestamp_type: TimestampType::Creation,
        offset,
        sequence: offset as i32,
        timestamp: 0,
        key: Some(Bytes::from(vec![0, 0, 0, if abort { 0 } else { 1 }])),
        value: Some(Bytes::from_static(&[0, 1, 0, 0])),
        headers: Default::default(),
        delete_horizon: false,
    };
    encoded(&[record])
}
