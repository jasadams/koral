// Modified for Koral from flink-runtime streaming/runtime/tasks/StreamTask.java at
// c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! The context a task's mails run against.
//!
//! A Java mail is a closure over the `StreamTask`. A Rust mail crosses threads, so it must be
//! `Send`, and the task's operators are not (see [`crate::tasks::mailbox::MailCommand`]): the
//! mailbox thread hands each mail the task, as this trait, and the mail calls the part of the
//! task it is for.

use crate::tasks::mailbox::MailboxExecutor;

/// What a mail may do to the task that runs it.
pub trait TaskContext: 'static {
    /// Flink `StreamTask.invokeProcessingTimeCallback`: a timer that the timer thread fired, with
    /// the time it was registered for. The callback is the operator's and stays on this thread.
    fn invoke_processing_time_callback(&mut self, timer_id: u64, timestamp: i64);
}

/// The executor of the task thread: Flink's `MailboxExecutor` of a `StreamTask`.
pub type TaskMailboxExecutor = MailboxExecutor<dyn TaskContext>;
