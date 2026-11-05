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
// Modified for Koral: covers the standard source events at c48b1f17.

use koral_runtime::source::event::{
    AddSplitEvent, NoMoreSplitsEvent, ReaderRegistrationEvent, RequestSplitEvent,
};
use koral_runtime::test_utils::{TestSplit, TestSplitSerializer};

#[test]
fn add_split_event_keeps_the_serializer_version_and_bytes() {
    let serializer = TestSplitSerializer;
    let event =
        AddSplitEvent::new(&[TestSplit::new("a"), TestSplit::new("b")], &serializer).unwrap();

    assert_eq!(event.serializer_version(), 1);
    assert_eq!(event.splits(), [b"a".to_vec(), b"b".to_vec()]);
}

#[test]
fn reader_registration_keeps_raw_split_bytes_and_location() {
    let serializer = TestSplitSerializer;
    let event = ReaderRegistrationEvent::create(
        3,
        "host-a".to_owned(),
        &[TestSplit::new("split-1")],
        &serializer,
    )
    .unwrap();

    assert_eq!(event.subtask_id(), 3);
    assert_eq!(event.location(), "host-a");
    assert_eq!(event.splits(), [b"split-1".to_vec()]);
}

#[test]
fn request_split_event_carries_an_optional_hostname() {
    assert_eq!(RequestSplitEvent::new(None).hostname(), None);
    assert_eq!(
        RequestSplitEvent::new(Some("host-b".to_owned())).hostname(),
        Some("host-b")
    );
}

#[test]
fn no_more_splits_event_is_a_unit_marker() {
    let event = NoMoreSplitsEvent;
    assert_eq!(format!("{event:?}"), "NoMoreSplitsEvent");
}
