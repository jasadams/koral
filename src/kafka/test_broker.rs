//! A scripted Kafka cluster for the producer's tests: real connections and the real wire
//! protocol, with the test deciding when and how each produce request is answered. It
//! serves what a producer asks for, `Metadata` and `Produce`, answers `ListOffsets`, and
//! takes a `Fetch`, which it answers only when the test says so.

use super::decompress;
use crate::kafka::batch::BatchBuilder;
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::records::{Record, RecordBatchDecoder};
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
    calls: mpsc::UnboundedSender<Call>,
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
            connections: Default::default(),
            silent_fetches: usize::MAX.into(),
            answered_fetches: usize::MAX.into(),
            end_error: Default::default(),
            fetches: Default::default(),
            closed: Default::default(),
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

    pub fn set_leader(&self, partition: i32, broker: i32) {
        self.state.leaders.lock().unwrap()[partition as usize] = broker;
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
            let mut response = fetched(&request);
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
            encode(header.correlation_id, version, &offsets(&request))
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
    t.name = request.topics.as_ref().unwrap()[0].name.clone();
    for (p, leader) in state.leaders.lock().unwrap().iter().enumerate() {
        let mut m = MetadataResponsePartition::default();
        m.partition_index = p as i32;
        m.leader_id = BrokerId(*leader);
        t.partitions.push(m);
    }
    response.topics.push(t);
    response
}

/// Two records at offsets 0 and 1, for a fetch from the start of them.
fn fetched(request: &FetchRequest) -> FetchResponse {
    let asked = &request.topics[0];
    let mut data = PartitionData::default();
    data.partition_index = asked.partitions[0].partition;
    data.high_watermark = 2;
    data.last_stable_offset = 2;
    if asked.partitions[0].fetch_offset == 0 {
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

/// The partition's records run from offset 0 to offset 2.
fn offsets(request: &ListOffsetsRequest) -> ListOffsetsResponse {
    let asked = &request.topics[0];
    let mut partition = ListOffsetsPartitionResponse::default();
    partition.partition_index = asked.partitions[0].partition_index;
    partition.offset = if asked.partitions[0].timestamp == -2 { 0 } else { 2 };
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
