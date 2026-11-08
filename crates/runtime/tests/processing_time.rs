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

use koral_connector_api::processing_time::ProcessingTimeService as _;
use koral_connector_api::util::clock::Clock;
use koral_runtime::processing_time::{
    ProcessingTimeCallback, ProcessingTimeService, TimerHandle, clock_processing_time,
};
use koral_runtime::test_utils::TestProcessingTimeService;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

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

struct FixedClock;

impl Clock for FixedClock {
    fn absolute_time_millis(&self) -> i64 {
        123
    }

    fn relative_time_millis(&self) -> i64 {
        456
    }

    fn relative_time_nanos(&self) -> i64 {
        789
    }
}

struct DefaultMethodService;

impl koral_connector_api::processing_time::ProcessingTimeService for DefaultMethodService {
    fn get_current_processing_time(&self) -> i64 {
        clock_processing_time(self)
    }

    fn register_timer(
        &self,
        _timestamp: i64,
        _target: Box<dyn ProcessingTimeCallback>,
    ) -> Box<dyn TimerHandle> {
        panic!("not used")
    }
}

impl ProcessingTimeService for DefaultMethodService {
    fn get_clock(&self) -> Arc<dyn Clock> {
        Arc::new(FixedClock)
    }

    fn schedule_at_fixed_rate(
        &self,
        _callback: Box<dyn ProcessingTimeCallback>,
        _initial_delay: i64,
        _period: i64,
    ) -> Box<dyn TimerHandle> {
        panic!("not used")
    }

    fn schedule_with_fixed_delay(
        &self,
        _callback: Box<dyn ProcessingTimeCallback>,
        _initial_delay: i64,
        _period: i64,
    ) -> Box<dyn TimerHandle> {
        panic!("not used")
    }

    fn quiesce(&self) -> koral_runtime::concurrent::CompletableFuture<()> {
        panic!("not used")
    }
}

struct CancelSelf {
    handle: Rc<RefCell<Option<Box<dyn TimerHandle>>>>,
    fired: Rc<Cell<bool>>,
}

impl ProcessingTimeCallback for CancelSelf {
    fn on_processing_time(&mut self, _timestamp: i64) {
        self.fired.set(true);
        if let Some(handle) = self.handle.borrow().as_ref() {
            handle.cancel();
        }
    }
}

#[test]
fn the_default_processing_time_uses_the_clock() {
    assert_eq!(DefaultMethodService.get_current_processing_time(), 123);
}

#[test]
fn a_callback_can_cancel_its_own_timer() {
    let service = TestProcessingTimeService::with_current_time(0);
    let handle_slot = Rc::new(RefCell::new(None));
    let fired = Rc::new(Cell::new(false));
    let handle = service.register_timer(
        10,
        Box::new(CancelSelf {
            handle: handle_slot.clone(),
            fired: fired.clone(),
        }),
    );
    *handle_slot.borrow_mut() = Some(handle);

    service.set_current_time(10);

    assert!(fired.get());
    let slot = handle_slot.borrow();
    let handle = slot.as_ref().expect("the handle is stored");
    assert!(handle.is_cancelled());
    assert!(!handle.cancel());
}

#[test]
fn a_periodic_timer_at_max_stops_instead_of_spinning() {
    let service = TestProcessingTimeService::with_current_time(0);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    service.schedule_at_fixed_rate(callback(&timestamps), i64::MAX, 1);

    service.set_current_time(i64::MAX);

    assert_eq!(*timestamps.borrow(), [i64::MAX]);
    assert_eq!(service.get_num_active_timers(), 0);
}

#[test]
fn the_default_clock_wraps_relative_nanos_as_upstream_does() {
    let service = TestProcessingTimeService::new();
    assert_eq!(service.get_clock().relative_time_nanos(), 0);
}

#[test]
fn post_quiesce_fixed_rate_returns_a_mock_for_any_period() {
    let service = TestProcessingTimeService::with_current_time(0);
    service.quiesce();
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    let mock = service.schedule_at_fixed_rate(callback(&timestamps), 10, 0);

    assert!(!mock.is_cancelled());
    assert!(mock.cancel());
    service.set_current_time(100);
    assert!(timestamps.borrow().is_empty());
}

#[test]
#[should_panic(expected = "terminated")]
fn fixed_rate_after_shutdown_panics() {
    let service = TestProcessingTimeService::with_current_time(0);
    service.shutdown_service();
    service.schedule_with_fixed_delay(callback(&Rc::new(RefCell::new(Vec::new()))), 1, 1);
}

#[test]
fn the_initial_fixed_rate_deadline_wraps_like_upstream() {
    let service = TestProcessingTimeService::with_current_time(10);
    let timestamps = Rc::new(RefCell::new(Vec::new()));
    let deadline = 10i64.wrapping_add(i64::MAX);
    service.schedule_at_fixed_rate(callback(&timestamps), i64::MAX, 5);

    service.set_current_time(deadline);

    assert_eq!(*timestamps.borrow(), [deadline]);
}
