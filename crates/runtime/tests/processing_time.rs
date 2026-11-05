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
// Modified for Koral from flink-runtime
// streaming/runtime/tasks/TestProcessingTimeService.java: the deterministic
// test service is the unit under test here. These scenarios are Koral's; the
// upstream class is test support, not a test class with a matching case list.

//! Behaviour of the injected processing-time service, exercised through the
//! deterministic test implementation.

use koral_runtime::processing_time::{ProcessingTimeCallback, ProcessingTimeService};
use koral_runtime::test_utils::TestProcessingTimeService;
use std::cell::RefCell;
use std::rc::Rc;

struct RecordCallback {
    timestamps: Rc<RefCell<Vec<i64>>>,
}

impl ProcessingTimeCallback for RecordCallback {
    fn on_processing_time(&mut self, timestamp: i64) {
        self.timestamps.borrow_mut().push(timestamp);
    }
}

fn callback(timestamps: &Rc<RefCell<Vec<i64>>>) -> Box<dyn ProcessingTimeCallback> {
    Box::new(RecordCallback {
        timestamps: timestamps.clone(),
    })
}

#[test]
fn the_clock_tracks_the_manual_processing_time() {
    let service = TestProcessingTimeService::with_current_time(42);
    let clock = service.get_clock();

    assert_eq!(clock.absolute_time_millis(), 42);
    assert_eq!(clock.relative_time_millis(), 42);
    assert_eq!(clock.relative_time_nanos(), 42_000_000);

    service.set_current_time(100);
    assert_eq!(clock.absolute_time_millis(), 100);
}

#[test]
fn a_timer_fires_once_at_its_deadline() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    service.register_timer(10, callback(&timestamps));

    service.set_current_time(9);
    assert!(timestamps.borrow().is_empty());

    service.set_current_time(10);
    assert_eq!(*timestamps.borrow(), [10]);

    service.advance(100);
    assert_eq!(*timestamps.borrow(), [10]);
}

#[test]
fn a_cancelled_timer_never_fires() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    let handle = service.register_timer(10, callback(&timestamps));

    assert!(handle.cancel());
    assert!(handle.is_cancelled());
    assert!(!handle.cancel());

    service.set_current_time(100);
    assert!(timestamps.borrow().is_empty());
}

#[test]
fn a_periodic_timer_reschedules_itself() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    let handle = service.schedule_at_fixed_rate(callback(&timestamps), 10, 5);

    service.set_current_time(10);
    assert_eq!(*timestamps.borrow(), [10]);
    assert_eq!(service.get_num_active_timers(), 1);

    service.set_current_time(20);
    assert_eq!(*timestamps.borrow(), [10, 15, 20]);

    assert!(handle.cancel());
    service.set_current_time(100);
    assert_eq!(*timestamps.borrow(), [10, 15, 20]);
}

#[test]
fn quiesce_prevents_pending_and_new_timers_from_firing() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    service.register_timer(10, callback(&timestamps));
    let quiesced = service.quiesce();
    assert!(quiesced.is_done());

    // Quiescing cancels the pending timer; a timer registered afterwards gets
    // upstream's never-firing mock handle, which can still be cancelled.
    let mock = service.register_timer(20, callback(&timestamps));
    assert!(!mock.is_cancelled());
    assert!(mock.cancel());
    assert!(mock.is_cancelled());
    service.set_current_time(100);

    assert!(timestamps.borrow().is_empty());
}

#[test]
fn a_fixed_delay_timer_reschedules_itself() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    service.schedule_with_fixed_delay(callback(&timestamps), 10, 7);

    service.set_current_time(10);
    assert_eq!(*timestamps.borrow(), [10]);

    service.set_current_time(24);
    assert_eq!(*timestamps.borrow(), [10, 17, 24]);
}

#[test]
#[should_panic(expected = "terminated")]
fn registering_after_shutdown_panics() {
    let service = TestProcessingTimeService::with_current_time(0);
    service.shutdown_service();
    service.register_timer(10, callback(&Rc::new(RefCell::new(Vec::new()))));
}

#[test]
fn timers_fire_in_deadline_order() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    service.register_timer(30, callback(&timestamps));
    service.register_timer(10, callback(&timestamps));
    service.register_timer(20, callback(&timestamps));

    service.set_current_time(30);

    assert_eq!(*timestamps.borrow(), [10, 20, 30]);
}
