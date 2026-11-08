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
// Modified for Koral from sink/internal/{Backchannel,BackchannelFactory,BackchannelImpl,ReadableBackchannel,WritableBackchannel,TransactionFinished}.java and BackchannelImplTest.java
// at flink-connector-kafka v5.0.0 (2960af0eb26dfac3e224f5edf1db6f867888c62f).

//! The channel on which a committer tells the writer that a transaction has finished.
//!
//! The writer keeps the transactions it handed to the committer until it hears that they are
//! finished, because it writes them into its state. A channel is identified by the subtask and the
//! transactional id prefix; it exists from the first end that is opened until both are closed,
//! and keeps the messages that are sent before the reading end is opened.

use super::IllegalStateException;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// A transaction that has ended. The committer sends it to the writer, which recycles the
/// transaction's slot if the transaction was committed.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TransactionFinished {
    transaction_id: String,
    success: bool,
}

impl TransactionFinished {
    pub fn new(transaction_id: impl Into<String>, success: bool) -> Self {
        Self {
            transaction_id: transaction_id.into(),
            success,
        }
    }

    pub fn successful(transactional_id: impl Into<String>) -> Self {
        Self::new(transactional_id, true)
    }

    pub fn erroneously(transactional_id: impl Into<String>) -> Self {
        Self::new(transactional_id, false)
    }

    pub fn get_transaction_id(&self) -> &str {
        &self.transaction_id
    }

    pub fn is_success(&self) -> bool {
        self.success
    }
}

impl fmt::Display for TransactionFinished {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TransactionFinished{{transactionId='{}', success={}}}",
            self.transaction_id, self.success
        )
    }
}

struct ChannelState<T> {
    messages: VecDeque<T>,
    readable: bool,
    writable: bool,
}

/// `BackchannelImpl`.
struct BackchannelImpl<T> {
    state: Mutex<ChannelState<T>>,
}

type ChannelKey = (i32, String);

/// `BackchannelFactory`: hands out the two ends of the channel of a subtask and prefix.
pub struct BackchannelFactory<T> {
    backchannels: Mutex<HashMap<ChannelKey, Arc<BackchannelImpl<T>>>>,
}

impl BackchannelFactory<TransactionFinished> {
    /// `BackchannelFactory.getInstance()`: the process-wide factory the sink uses.
    pub fn get_instance() -> &'static Self {
        static INSTANCE: OnceLock<BackchannelFactory<TransactionFinished>> = OnceLock::new();
        INSTANCE.get_or_init(BackchannelFactory::new)
    }
}

impl<T> Default for BackchannelFactory<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> BackchannelFactory<T> {
    pub fn new() -> Self {
        Self {
            backchannels: Mutex::new(HashMap::new()),
        }
    }

    pub fn get_readable_backchannel(
        &'static self,
        subtask_id: i32,
        transactional_id_prefix: &str,
    ) -> Result<ReadableBackchannel<T>, IllegalStateException> {
        self.open(subtask_id, transactional_id_prefix, End::Readable)
            .map(|channel| ReadableBackchannel { end: channel })
    }

    pub fn get_writable_backchannel(
        &'static self,
        subtask_id: i32,
        transactional_id_prefix: &str,
    ) -> Result<WritableBackchannel<T>, IllegalStateException> {
        self.open(subtask_id, transactional_id_prefix, End::Writable)
            .map(|channel| WritableBackchannel { end: channel })
    }

    fn open(
        &'static self,
        subtask_id: i32,
        transactional_id_prefix: &str,
        end: End,
    ) -> Result<OpenEnd<T>, IllegalStateException> {
        let key: ChannelKey = (subtask_id, transactional_id_prefix.to_owned());
        let mut backchannels = self
            .backchannels
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let channel = backchannels
            .entry(key.clone())
            .or_insert_with(|| {
                Arc::new(BackchannelImpl {
                    state: Mutex::new(ChannelState {
                        messages: VecDeque::new(),
                        readable: false,
                        writable: false,
                    }),
                })
            })
            .clone();
        let mut state = channel.state.lock().unwrap_or_else(PoisonError::into_inner);
        let already = match end {
            End::Readable => std::mem::replace(&mut state.readable, true),
            End::Writable => std::mem::replace(&mut state.writable, true),
        };
        let unused = !state.readable && !state.writable;
        drop(state);
        if already {
            // The existing end keeps the channel; one that this call created for nothing is
            // dropped again.
            if unused {
                backchannels.remove(&key);
            }
            return Err(IllegalStateException::new(format!(
                "Found duplicate transactionalIdPrefix for multiple Kafka sinks: {transactional_id_prefix}. Transactional id prefixes need to be unique. You may experience memory leaks without fixing this."
            )));
        }
        Ok(OpenEnd {
            factory: self,
            key,
            channel,
            end,
        })
    }

    fn close(&self, key: &ChannelKey, channel: &Arc<BackchannelImpl<T>>, end: End) {
        let mut backchannels = self
            .backchannels
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut state = channel.state.lock().unwrap_or_else(PoisonError::into_inner);
        match end {
            End::Readable => state.readable = false,
            End::Writable => state.writable = false,
        }
        if !state.readable && !state.writable {
            drop(state);
            backchannels.remove(key);
        }
    }

    /// The number of channels that exist.
    pub fn len(&self) -> usize {
        self.backchannels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone, Copy)]
enum End {
    Readable,
    Writable,
}

struct OpenEnd<T: 'static> {
    factory: &'static BackchannelFactory<T>,
    key: ChannelKey,
    channel: Arc<BackchannelImpl<T>>,
    end: End,
}

impl<T> OpenEnd<T> {
    fn is_established(&self) -> bool {
        let state = self
            .channel
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.readable && state.writable
    }
}

impl<T> Drop for OpenEnd<T> {
    fn drop(&mut self) {
        self.factory.close(&self.key, &self.channel, self.end);
    }
}

/// `WritableBackchannel`: closed when dropped.
pub struct WritableBackchannel<T: 'static> {
    end: OpenEnd<T>,
}

impl<T> WritableBackchannel<T> {
    pub fn send(&self, message: T) {
        self.end
            .channel
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .messages
            .push_back(message);
    }

    /// Whether the reading end is open as well.
    pub fn is_established(&self) -> bool {
        self.end.is_established()
    }
}

/// `ReadableBackchannel`: closed when dropped.
pub struct ReadableBackchannel<T: 'static> {
    end: OpenEnd<T>,
}

impl<T> ReadableBackchannel<T> {
    /// The oldest message, if there is one.
    pub fn poll(&self) -> Option<T> {
        self.end
            .channel
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .messages
            .pop_front()
    }

    /// Whether the writing end is open as well.
    pub fn is_established(&self) -> bool {
        self.end.is_established()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    const PREFIX: &str = "PREFIX";

    fn factory() -> &'static BackchannelFactory<String> {
        Box::leak(Box::new(BackchannelFactory::new()))
    }

    /// `BackchannelImplTest.testBasicSend`.
    #[test]
    fn test_basic_send() {
        let f = factory();
        let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        writable.send("Test message".to_owned());
        assert_eq!(readable.poll().as_deref(), Some("Test message"));
    }

    /// `testSendBeforeEstablish`.
    #[test]
    fn test_send_before_establish() {
        let f = factory();
        let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        assert!(!writable.is_established());
        writable.send("Test message".to_owned());
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        assert!(readable.is_established());
        assert_eq!(readable.poll().as_deref(), Some("Test message"));
    }

    /// `testPollBeforeEstablish`.
    #[test]
    fn test_poll_before_establish() {
        let f = factory();
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        assert!(!readable.is_established());
        assert_eq!(readable.poll(), None);
    }

    /// `testBasicSendTwoThreads`.
    #[test]
    fn test_basic_send_two_threads() {
        let f = factory();
        let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        let before_send = Arc::new(Barrier::new(2));
        let after_send = Arc::new(Barrier::new(2));
        let (b, a) = (before_send.clone(), after_send.clone());
        let task = std::thread::spawn(move || {
            let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
            b.wait();
            a.wait();
            assert_eq!(readable.poll().as_deref(), Some("Test message"));
        });
        before_send.wait();
        writable.send("Test message".to_owned());
        after_send.wait();
        task.join().unwrap();
    }

    /// `testSendBeforeEstablishTwoThreads`.
    #[test]
    fn test_send_before_establish_two_threads() {
        let f = factory();
        let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        let before_establish = Arc::new(Barrier::new(2));
        let b = before_establish.clone();
        let task = std::thread::spawn(move || {
            b.wait();
            let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
            assert_eq!(readable.poll().as_deref(), Some("Test message"));
        });
        writable.send("Test message".to_owned());
        before_establish.wait();
        task.join().unwrap();
    }

    /// `testPollBeforeEstablishTwoThreads`.
    #[test]
    fn test_poll_before_establish_two_threads() {
        let f = factory();
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        let before_establish = Arc::new(Barrier::new(2));
        let after_establish = Arc::new(Barrier::new(2));
        let after_send = Arc::new(Barrier::new(2));
        let (b, e, s) = (
            before_establish.clone(),
            after_establish.clone(),
            after_send.clone(),
        );
        let task = std::thread::spawn(move || {
            b.wait();
            let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
            e.wait();
            writable.send("Test message".to_owned());
            s.wait();
        });
        assert!(!readable.is_established());
        assert_eq!(readable.poll(), None);
        before_establish.wait();
        after_establish.wait();
        assert!(readable.is_established());
        after_send.wait();
        assert_eq!(readable.poll().as_deref(), Some("Test message"));
        task.join().unwrap();
        // writable channel cleaned up
        assert!(!readable.is_established());
    }

    /// `testDuplicatePrefix`.
    #[test]
    fn test_duplicate_prefix() {
        let f = factory();
        let _writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        let error = f.get_writable_backchannel(1, PREFIX).err().unwrap();
        assert!(error.to_string().contains("duplicate"), "{error}");
    }

    /// `testPrefixReuse`.
    #[test]
    fn test_prefix_reuse() {
        let f = factory();
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        assert!(!readable.is_established());
        {
            let _writable = f.get_writable_backchannel(1, PREFIX).unwrap();
            assert!(readable.is_established());
        }
        assert!(!readable.is_established());
        {
            let _writable = f.get_writable_backchannel(1, PREFIX).unwrap();
            assert!(readable.is_established());
        }
        assert!(!readable.is_established());
    }

    #[test]
    fn a_channel_exists_until_both_ends_are_closed_and_a_duplicate_does_not_keep_it() {
        let f = factory();
        assert!(f.is_empty());
        let writable = f.get_writable_backchannel(1, PREFIX).unwrap();
        assert_eq!(f.len(), 1);
        assert!(f.get_writable_backchannel(1, PREFIX).is_err());
        assert_eq!(f.len(), 1);
        let readable = f.get_readable_backchannel(1, PREFIX).unwrap();
        drop(writable);
        assert_eq!(f.len(), 1);
        drop(readable);
        assert!(f.is_empty());
    }

    #[test]
    fn channels_of_other_subtasks_and_prefixes_are_independent() {
        let f = factory();
        let w1 = f.get_writable_backchannel(1, PREFIX).unwrap();
        let r2 = f.get_readable_backchannel(2, PREFIX).unwrap();
        let r_other = f.get_readable_backchannel(1, "OTHER").unwrap();
        w1.send("x".to_owned());
        assert_eq!(r2.poll(), None);
        assert_eq!(r_other.poll(), None);
        assert!(!r2.is_established());
    }

    #[test]
    fn a_transaction_finished_has_flinks_text_and_equality() {
        assert_eq!(
            TransactionFinished::successful("a").to_string(),
            "TransactionFinished{transactionId='a', success=true}"
        );
        assert_eq!(
            TransactionFinished::erroneously("a"),
            TransactionFinished::new("a", false)
        );
        assert_ne!(
            TransactionFinished::successful("a"),
            TransactionFinished::erroneously("a")
        );
    }
}
