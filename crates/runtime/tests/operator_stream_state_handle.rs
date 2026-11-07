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
// Modified for Koral from flink-runtime state/
// {OperatorStreamStateHandleTest,OperatorStreamStateHandle,OperatorStateHandle}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.
//
// Only `SplitDistribute` is ever produced by this port; `Union` and
// `Broadcast` exist solely to keep the three ordinals fixed for
// serialization, and the state they would carry is deferred (see
// docs/flink-port.md).

use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::state::{
    ByteStreamStateHandle, OperatorStateDistributionMode, OperatorStateMetaInfo,
    OperatorStatePartitions, OperatorStreamStateHandle, PhysicalStateHandleId, StateInputStream,
    StateObject, StreamStateHandle,
};
use koral_runtime::test_utils::NoopStateInputStream;
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

/// Flink `OperatorStreamStateHandleTest.testFixedEnumOrder`: the ordinal of
/// every `Mode` value is fixed forever because it is serialized as a byte.
#[test]
fn distribution_mode_ordinals_are_fixed() {
    assert_eq!(OperatorStateDistributionMode::SplitDistribute as u8, 0);
    assert_eq!(OperatorStateDistributionMode::Union as u8, 1);
    assert_eq!(OperatorStateDistributionMode::Broadcast as u8, 2);
}

/// Flink's `Mode.values()).hasSize(3)`: exactly three ordinals exist. An
/// exhaustive match (rather than three independent `assert_eq!`s) fails to
/// compile if a variant is ever added, so this is a compile-time guarantee
/// rather than a runtime count.
#[test]
fn distribution_mode_has_exactly_three_values() {
    fn ordinal(mode: OperatorStateDistributionMode) -> u8 {
        match mode {
            OperatorStateDistributionMode::SplitDistribute => 0,
            OperatorStateDistributionMode::Union => 1,
            OperatorStateDistributionMode::Broadcast => 2,
        }
    }
    assert_eq!(ordinal(OperatorStateDistributionMode::SplitDistribute), 0);
    assert_eq!(ordinal(OperatorStateDistributionMode::Union), 1);
    assert_eq!(ordinal(OperatorStateDistributionMode::Broadcast), 2);
}

/// `distribution_mode()` returns whichever mode the `StateMetaInfo` was built
/// with, not just the one this port ever produces (`SplitDistribute`).
#[test]
fn state_meta_info_reports_every_distribution_mode_it_was_built_with() {
    assert_eq!(
        OperatorStateMetaInfo::new(vec![], OperatorStateDistributionMode::SplitDistribute)
            .distribution_mode(),
        OperatorStateDistributionMode::SplitDistribute
    );
    assert_eq!(
        OperatorStateMetaInfo::new(vec![], OperatorStateDistributionMode::Union)
            .distribution_mode(),
        OperatorStateDistributionMode::Union
    );
    assert_eq!(
        OperatorStateMetaInfo::new(vec![], OperatorStateDistributionMode::Broadcast)
            .distribution_mode(),
        OperatorStateDistributionMode::Broadcast
    );
}

/// `OperatorStatePartitions` iterates in registration order, not name order.
#[test]
fn partitions_iterate_in_registration_order() {
    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "b",
        OperatorStateMetaInfo::new(vec![1], OperatorStateDistributionMode::SplitDistribute),
    );
    partitions.insert(
        "a",
        OperatorStateMetaInfo::new(vec![2], OperatorStateDistributionMode::SplitDistribute),
    );
    let names: Vec<&str> = partitions.iter().map(|(name, _)| name).collect();
    assert_eq!(names, vec!["b", "a"]);
    assert_eq!(partitions.len(), 2);
    assert!(!partitions.is_empty());
}

/// Flink `Map.equals`: two partition maps are equal when they hold the same keys with
/// equal values, whatever order the entries were registered in.
#[test]
fn partitions_compare_by_key_regardless_of_registration_order() {
    let info = |offset: i64| {
        OperatorStateMetaInfo::new(vec![offset], OperatorStateDistributionMode::SplitDistribute)
    };
    let mut forward = OperatorStatePartitions::new();
    forward.insert("a", info(1));
    forward.insert("b", info(2));
    let mut backward = OperatorStatePartitions::new();
    backward.insert("b", info(2));
    backward.insert("a", info(1));
    assert_eq!(forward, backward);

    let mut other_value = OperatorStatePartitions::new();
    other_value.insert("b", info(2));
    other_value.insert("a", info(9));
    assert_ne!(forward, other_value);

    let mut other_key = OperatorStatePartitions::new();
    other_key.insert("b", info(2));
    other_key.insert("c", info(1));
    assert_ne!(forward, other_key);

    let mut shorter = OperatorStatePartitions::new();
    shorter.insert("a", info(1));
    assert_ne!(forward, shorter);
    assert_ne!(shorter, forward);
}

/// Flink `Map.put`: inserting an already-registered name replaces its value
/// without moving its position.
#[test]
fn registering_the_same_name_twice_replaces_the_value_in_place() {
    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "b",
        OperatorStateMetaInfo::new(vec![1], OperatorStateDistributionMode::SplitDistribute),
    );
    partitions.insert(
        "a",
        OperatorStateMetaInfo::new(vec![2], OperatorStateDistributionMode::SplitDistribute),
    );
    partitions.insert(
        "b",
        OperatorStateMetaInfo::new(vec![99], OperatorStateDistributionMode::SplitDistribute),
    );

    let names: Vec<&str> = partitions.iter().map(|(name, _)| name).collect();
    assert_eq!(
        names,
        vec!["b", "a"],
        "the position of an existing name does not move"
    );
    assert_eq!(
        partitions.get("b").expect("b is registered").offsets(),
        &[99]
    );
    assert_eq!(partitions.len(), 2);
}

#[test]
fn a_byte_stream_handle_reports_its_own_name_and_data() {
    let handle = ByteStreamStateHandle::new("a", b"bytes".to_vec());
    assert_eq!(handle.handle_name(), "a");
    assert_eq!(handle.data(), b"bytes");
    assert_eq!(
        handle.stream_state_handle_id(),
        PhysicalStateHandleId::new("a")
    );
}

/// Flink's `getStreamStateHandleID` is stable across calls (it is derived
/// from the immutable handle name, not freshly generated).
#[test]
fn a_handles_id_is_stable_across_calls() {
    let handle = ByteStreamStateHandle::new("stable", Vec::new());
    assert_eq!(
        handle.stream_state_handle_id(),
        handle.stream_state_handle_id()
    );
}

/// Flink's `OperatorStreamStateHandle.toString` embeds the partition map and the
/// delegate's own `toString`.
#[test]
fn an_operator_stream_state_handle_prints_as_flinks_to_string() {
    let mut partitions = OperatorStatePartitions::new();
    partitions.insert(
        "a",
        OperatorStateMetaInfo::new(vec![1, 5], OperatorStateDistributionMode::SplitDistribute),
    );
    partitions.insert(
        "b",
        OperatorStateMetaInfo::new(vec![], OperatorStateDistributionMode::Union),
    );
    let handle = OperatorStreamStateHandle::new(
        partitions,
        Arc::new(ByteStreamStateHandle::new("name", b"abc".to_vec())),
    );
    assert_eq!(
        format!("{handle:?}"),
        "OperatorStateHandle{stateNameToPartitionOffsets=\
         {a=StateMetaInfo{offsets=[1, 5], distributionMode=SPLIT_DISTRIBUTE}, \
         b=StateMetaInfo{offsets=[], distributionMode=UNION}}, \
         delegateStateHandle=ByteStreamStateHandle{handleName='name', dataBytes=3}}"
    );
    assert_eq!(
        format!("{:?}", OperatorStatePartitions::new()),
        "{}",
        "an empty map prints as Java's does"
    );
}

/// A delegate that records whether it was discarded. `ByteStreamStateHandle`'s
/// own `discard_state` is itself a no-op, so a delegate that is not would
/// otherwise look identical to one `OperatorStreamStateHandle` never calls.
#[derive(Debug)]
struct TrackingDelegate {
    discarded: Arc<AtomicBool>,
    discard_calls: Arc<AtomicUsize>,
}

impl StateObject for TrackingDelegate {
    fn discard_state(&self) -> CompletableFuture<()> {
        self.discard_calls.fetch_add(1, Ordering::SeqCst);
        self.discarded.store(true, Ordering::SeqCst);
        CompletableFuture::completed(())
    }
}

impl StreamStateHandle for TrackingDelegate {
    fn open_input_stream(&self) -> std::io::Result<Box<dyn StateInputStream>> {
        Ok(Box::new(NoopStateInputStream))
    }

    fn as_bytes_if_in_memory(&self) -> Option<&[u8]> {
        None
    }

    fn stream_state_handle_id(&self) -> PhysicalStateHandleId {
        PhysicalStateHandleId::new("tracking-delegate")
    }

    fn state_size(&self) -> i64 {
        42
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[test]
fn an_operator_stream_state_handles_discard_delegates_to_its_stream_handle() {
    let discarded = Arc::new(AtomicBool::new(false));
    let discard_calls = Arc::new(AtomicUsize::new(0));
    let delegate = Arc::new(TrackingDelegate {
        discarded: Arc::clone(&discarded),
        discard_calls: Arc::clone(&discard_calls),
    }) as Arc<dyn StreamStateHandle>;
    let handle = OperatorStreamStateHandle::new(OperatorStatePartitions::new(), delegate);

    assert_eq!(handle.state_size(), 42);
    handle
        .discard_state()
        .get_timeout(Duration::from_secs(1))
        .unwrap();
    assert!(discarded.load(Ordering::SeqCst));
    assert_eq!(discard_calls.load(Ordering::SeqCst), 1);
}

/// `as_any` must return `self`, not the delegate: a caller downcasting an
/// `Arc<dyn StreamStateHandle>` to `OperatorStreamStateHandle` must succeed.
#[test]
fn an_operator_stream_state_handles_as_any_returns_itself_not_the_delegate() {
    let delegate =
        Arc::new(ByteStreamStateHandle::new("delegate", Vec::new())) as Arc<dyn StreamStateHandle>;
    let handle: Arc<dyn StreamStateHandle> = Arc::new(OperatorStreamStateHandle::new(
        OperatorStatePartitions::new(),
        delegate,
    ));
    assert!(
        handle
            .as_any()
            .downcast_ref::<OperatorStreamStateHandle>()
            .is_some()
    );
    assert!(
        handle
            .as_any()
            .downcast_ref::<ByteStreamStateHandle>()
            .is_none()
    );
}

/// Flink `OperatorStreamStateHandle`: every `StreamStateHandle` method
/// delegates to the wrapped stream handle, and the partition-offset map and
/// its `StateMetaInfo` entries round-trip unchanged.
#[test]
fn an_operator_stream_state_handle_delegates_to_its_stream_handle() {
    let delegate = Arc::new(ByteStreamStateHandle::new(
        "distinctive-delegate-id",
        b"partitioned".to_vec(),
    ));
    let delegate_dyn = Arc::clone(&delegate) as Arc<dyn StreamStateHandle>;
    let mut offsets = OperatorStatePartitions::new();
    offsets.insert(
        "SPLIT_DISTRIBUTE",
        OperatorStateMetaInfo::new(vec![0, 5], OperatorStateDistributionMode::SplitDistribute),
    );
    let handle = OperatorStreamStateHandle::new(offsets.clone(), Arc::clone(&delegate_dyn));

    assert_eq!(handle.state_size(), delegate.state_size());
    assert_eq!(
        handle.as_bytes_if_in_memory(),
        delegate.as_bytes_if_in_memory()
    );
    assert_eq!(
        handle.stream_state_handle_id(),
        delegate.stream_state_handle_id()
    );
    assert_eq!(handle.state_name_to_partition_offsets(), &offsets);
    let entry = handle
        .state_name_to_partition_offsets()
        .get("SPLIT_DISTRIBUTE")
        .expect("the registered partition");
    assert_eq!(entry.offsets(), &[0, 5]);
    assert_eq!(
        entry.distribution_mode(),
        OperatorStateDistributionMode::SplitDistribute
    );
    assert!(
        Arc::ptr_eq(handle.delegate_state_handle(), &delegate_dyn),
        "the delegate is the same handle, not a copy"
    );
    assert!(
        format!("{handle:?}").contains("distinctive-delegate-id"),
        "Debug includes the delegate handle's own id, not just the \
         `delegateStateHandle=` field name: {handle:?}"
    );

    let mut read_back = Vec::new();
    std::io::Read::read_to_end(&mut handle.open_input_stream().unwrap(), &mut read_back).unwrap();
    assert_eq!(read_back, b"partitioned");

    handle
        .discard_state()
        .get_timeout(Duration::from_secs(1))
        .unwrap();
}
