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
// streaming/runtime/tasks/mailbox/{TaskMailboxImplTest,MailboxExecutorImplTest,
// TaskMailboxProcessorTest}.java at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Ported tests of the task mailbox, its executor and the mailbox processor.
//!
//! Differences from Flink's tests, each forced by Rust:
//!
//! - A mail is identified by its description (Java's `isEqualTo` is object identity).
//! - `testRunExclusively` is `a_put_if_open_cannot_interleave_with_close`: Rust's lock is not
//!   reentrant, so the check-and-put that `runExclusively` guarded is one method.
//! - `testIsIdle` is not ported: `MailboxExecutorImpl.isIdle` is not ported.
//! - The processor's metrics assertion of `testRunDefaultActionAndMails` is dropped with the
//!   metrics.
//! - Java's cancelled `FutureTaskWithException` is a [`CompletableFuture`] that completed
//!   exceptionally.

use koral_runtime::concurrent::CompletableFuture;
use koral_runtime::operators::OperatorError;
use koral_runtime::tasks::mailbox::{
    MAX_PRIORITY, Mail, MailOptions, MailboxClosedError, MailboxController, MailboxDefaultAction,
    MailboxExecutor, MailboxProcessor, MailboxState, TaskMailbox,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const DEFAULT_PRIORITY: i32 = 0;

fn no_op(options: MailOptions, priority: i32, name: &str) -> Mail<()> {
    Mail::with_options(options, Box::new(|_| Ok(())), priority, name)
}

fn plain(priority: i32, name: &str) -> Mail<()> {
    no_op(MailOptions::options(), priority, name)
}

fn urgent(priority: i32, name: &str) -> Mail<()> {
    no_op(MailOptions::urgent(), priority, name)
}

fn name(mail: Option<Mail<()>>) -> String {
    format!("{:?}", mail.expect("a mail"))
}

fn take_name(mailbox: &TaskMailbox<()>) -> String {
    format!("{:?}", mailbox.take(DEFAULT_PRIORITY).expect("a mail"))
}

fn try_take_name(mailbox: &TaskMailbox<()>) -> String {
    name(mailbox.try_take(DEFAULT_PRIORITY).expect("open"))
}

// ---- TaskMailboxImplTest ----

#[test]
fn contracts() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    assert!(!mailbox.has_mail());
    for index in 0..10 {
        mailbox
            .put(plain(DEFAULT_PRIORITY, &format!("mail {index}")))
            .unwrap();
        assert!(mailbox.has_mail());
    }
    for index in 0..10 {
        assert_eq!(take_name(&mailbox), format!("mail {index}"));
        assert_eq!(mailbox.has_mail(), index != 9);
    }
}

/// `testPutTake`: n writers, one reader.
fn put_take(take: impl Fn(&TaskMailbox<()>) -> Mail<()>) {
    const THREADS: usize = 10;
    const MAILS_PER_THREAD: usize = 1000;
    let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
    let results: Arc<Vec<AtomicUsize>> =
        Arc::new((0..THREADS).map(|_| AtomicUsize::new(0)).collect());

    let writers: Vec<_> = (0..THREADS)
        .map(|thread_id| {
            let mailbox = Arc::clone(&mailbox);
            let results = Arc::clone(&results);
            thread::spawn(move || {
                for k in 0..MAILS_PER_THREAD {
                    let results = Arc::clone(&results);
                    mailbox
                        .put(Mail::new(
                            Box::new(move |_| {
                                results[thread_id].fetch_add(1, Ordering::SeqCst);
                                Ok(())
                            }),
                            DEFAULT_PRIORITY,
                            format!("result {k}"),
                        ))
                        .unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }

    let running = Arc::new(AtomicBool::new(true));
    let poison = Arc::clone(&running);
    mailbox
        .put(Mail::new(
            Box::new(move |_| {
                poison.store(false, Ordering::SeqCst);
                Ok(())
            }),
            DEFAULT_PRIORITY,
            "POISON_MAIL, DEFAULT_PRIORITY",
        ))
        .unwrap();
    while running.load(Ordering::SeqCst) {
        take(&mailbox).run(&mut ()).unwrap();
    }
    for result in results.iter() {
        assert_eq!(result.load(Ordering::SeqCst), MAILS_PER_THREAD);
    }
}

#[test]
fn concurrent_put_take_blocking() {
    put_take(|mailbox| mailbox.take(DEFAULT_PRIORITY).unwrap());
}

#[test]
fn concurrent_put_take_non_blocking_and_wait() {
    put_take(|mailbox| {
        loop {
            if let Some(mail) = mailbox.try_take(DEFAULT_PRIORITY).unwrap() {
                break mail;
            }
        }
    });
}

/// `testUnblocksInternal`: threads that put until the mailbox stops accepting mails all end
/// with the closed-mailbox error once `unblock` ran.
fn all_putting_unblocks(unblock: impl Fn(&TaskMailbox<()>)) {
    for is_urgent in [false, true] {
        let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
        let started = Arc::new(AtomicUsize::new(0));
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let mailbox = Arc::clone(&mailbox);
                let started = Arc::clone(&started);
                thread::spawn(move || {
                    started.fetch_add(1, Ordering::SeqCst);
                    loop {
                        let mail = if is_urgent {
                            urgent(MAX_PRIORITY, "NO_OP")
                        } else {
                            plain(DEFAULT_PRIORITY, "NO_OP")
                        };
                        if let Err(error) = mailbox.put(mail) {
                            return error;
                        }
                    }
                })
            })
            .collect();
        while started.load(Ordering::SeqCst) < 8 {
            thread::yield_now();
        }
        unblock(&mailbox);
        for thread in threads {
            let error: MailboxClosedError = thread.join().unwrap();
            assert!(error.to_string().contains("required to be in state OPEN"));
        }
    }
}

#[test]
fn close_unblocks() {
    all_putting_unblocks(|mailbox| {
        mailbox.close();
    });
}

#[test]
fn quiesce_unblocks() {
    all_putting_unblocks(|mailbox| mailbox.quiesce());
}

fn lifecycle_putting(mailbox: &TaskMailbox<()>) {
    assert!(mailbox.put(plain(DEFAULT_PRIORITY, "NO_OP")).is_err());
    assert!(mailbox.put(urgent(MAX_PRIORITY, "NO_OP")).is_err());
}

#[test]
fn life_cycle_quiesce() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.put(plain(DEFAULT_PRIORITY, "NO_OP")).unwrap();
    mailbox.put(plain(DEFAULT_PRIORITY, "NO_OP")).unwrap();
    mailbox.quiesce();
    assert_eq!(mailbox.state(), MailboxState::Quiesced);
    lifecycle_putting(&mailbox);
    mailbox.take(DEFAULT_PRIORITY).unwrap();
    assert!(mailbox.try_take(DEFAULT_PRIORITY).unwrap().is_some());
    assert!(mailbox.try_take(DEFAULT_PRIORITY).unwrap().is_none());
}

#[test]
fn life_cycle_close() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.close();
    assert_eq!(mailbox.state(), MailboxState::Closed);
    lifecycle_putting(&mailbox);
    assert!(mailbox.take(DEFAULT_PRIORITY).is_err());
    assert!(mailbox.try_take(DEFAULT_PRIORITY).is_err());
}

#[test]
fn put_as_head_with_priority() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.put(plain(1, "mailC")).unwrap();
    mailbox.put(plain(2, "mailB")).unwrap();
    mailbox.put(plain(1, "mailD")).unwrap();
    mailbox.put(urgent(2, "mailA")).unwrap();

    assert_eq!(format!("{:?}", mailbox.take(2).unwrap()), "mailA");
    assert_eq!(format!("{:?}", mailbox.take(2).unwrap()), "mailB");
    assert!(mailbox.try_take(2).unwrap().is_none());

    assert_eq!(format!("{:?}", mailbox.take(1).unwrap()), "mailC");
    assert_eq!(format!("{:?}", mailbox.take(1).unwrap()), "mailD");
    assert!(mailbox.try_take(1).unwrap().is_none());
}

#[test]
fn put_with_priority_and_reading_from_main_mailbox() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.put(plain(1, "mailC")).unwrap();
    mailbox.put(plain(2, "mailB")).unwrap();
    mailbox.put(plain(1, "mailD")).unwrap();
    mailbox.put(urgent(2, "mailA")).unwrap();

    // The same order for the non-priority and the priority mails on top.
    assert_eq!(take_name(&mailbox), "mailA");
    assert_eq!(take_name(&mailbox), "mailC");
    assert_eq!(take_name(&mailbox), "mailB");
    assert_eq!(take_name(&mailbox), "mailD");
}

#[test]
fn batch_and_non_batch_take() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    let names: Vec<String> = (0..6).map(|index| index.to_string()).collect();

    // A batch of 3 mails, then 3 more after it.
    for mail in &names[..3] {
        mailbox.put(plain(DEFAULT_PRIORITY, mail)).unwrap();
    }
    assert!(mailbox.create_batch());
    for mail in &names[3..] {
        mailbox.put(plain(DEFAULT_PRIORITY, mail)).unwrap();
    }

    // Every method takes from the batch.
    assert_eq!(name(mailbox.try_take_from_batch().unwrap()), names[0]);
    assert_eq!(try_take_name(&mailbox), names[1]);
    assert_eq!(take_name(&mailbox), names[2]);

    // The batch is empty, so only the regular methods work.
    assert!(mailbox.try_take_from_batch().unwrap().is_none());
    assert_eq!(try_take_name(&mailbox), names[3]);
    assert_eq!(take_name(&mailbox), names[4]);

    // One unprocessed mail is left.
    let dropped: Vec<String> = mailbox
        .close()
        .into_iter()
        .map(|mail| format!("{mail:?}"))
        .collect();
    assert_eq!(dropped, vec![names[5].clone()]);
}

#[test]
fn batch_drain() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.put(plain(MAX_PRIORITY, "mailA")).unwrap();
    assert!(mailbox.create_batch());
    mailbox.put(plain(MAX_PRIORITY, "mailB")).unwrap();

    let drained: Vec<String> = mailbox
        .drain()
        .into_iter()
        .map(|mail| format!("{mail:?}"))
        .collect();
    assert_eq!(drained, vec!["mailA", "mailB"]);
}

#[test]
fn batch_priority() {
    let mailbox = TaskMailbox::<()>::for_current_thread();
    mailbox.put(plain(1, "mailA")).unwrap();
    assert!(mailbox.create_batch());
    mailbox.put(plain(2, "mailB")).unwrap();

    assert_eq!(format!("{:?}", mailbox.take(2).unwrap()), "mailB");
    assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailA");
}

/// Stands in for `testRunExclusively`: no `close` falls between the state check and the put of
/// `put_if_open`, so every mail it reported as put is among the mails `close` drops.
#[test]
fn a_put_if_open_cannot_interleave_with_close() {
    for _ in 0..20 {
        let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
        let put = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicBool::new(false));
        let writer = {
            let (mailbox, put, started) =
                (Arc::clone(&mailbox), Arc::clone(&put), Arc::clone(&started));
            thread::spawn(move || {
                started.store(true, Ordering::SeqCst);
                for _ in 0..200 {
                    if mailbox.put_if_open(plain(1, "mailD")) {
                        put.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
        };
        while !started.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        let dropped = mailbox.close().len();
        writer.join().unwrap();
        assert_eq!(dropped, put.load(Ordering::SeqCst));
        assert_eq!(mailbox.size(), 0);
    }
}

fn put_mail(mailbox: &Arc<TaskMailbox<()>>, mail: Mail<()>, async_put: bool) {
    if async_put {
        let mailbox = Arc::clone(mailbox);
        thread::spawn(move || mailbox.put(mail).unwrap())
            .join()
            .unwrap();
    } else {
        mailbox.put(mail).unwrap();
    }
}

/// An urgent mail can be taken at once while the mails of the batch are being taken.
#[test]
fn put_high_priority_mail_during_taking_from_batch() {
    for async_put in [true, false] {
        let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
        mailbox.put(plain(DEFAULT_PRIORITY, "mailA")).unwrap();
        mailbox.put(plain(DEFAULT_PRIORITY, "mailB")).unwrap();
        assert!(mailbox.create_batch());
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailA");

        put_mail(&mailbox, urgent(DEFAULT_PRIORITY, "mailC"), async_put);

        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailC");
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailB");
    }
}

#[test]
fn mail_order_with_batch() {
    for async_put in [true, false] {
        let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
        let put = |mail: Mail<()>| put_mail(&mailbox, mail, async_put);
        let urgent = |name: &str| urgent(DEFAULT_PRIORITY, name);
        let plain = |name: &str| plain(DEFAULT_PRIORITY, name);

        put(plain("mail1"));
        put(plain("mail2"));
        put(plain("mail3"));
        put(plain("mail4"));
        assert!(mailbox.create_batch());
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail1");

        put(urgent("mailA"));
        put(urgent("mailB"));
        put(urgent("mailC"));
        // All urgent mails are taken first, by every kind of take method.
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailA");
        assert_eq!(try_take_name(&mailbox), "mailB");
        assert_eq!(take_name(&mailbox), "mailC");

        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail2");

        put(plain("mail5"));
        put(plain("mail6"));
        put(plain("mail7"));
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail3");

        put(urgent("mailD"));
        put(urgent("mailE"));
        assert!(mailbox.create_batch());
        put(urgent("mailF"));
        put(urgent("mailG"));

        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailD");
        assert_eq!(try_take_name(&mailbox), "mailE");
        assert_eq!(take_name(&mailbox), "mailF");
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailG");

        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail4");
        assert_eq!(try_take_name(&mailbox), "mail5");
        assert_eq!(take_name(&mailbox), "mail6");
        assert_eq!(try_take_name(&mailbox), "mail7");
    }
}

#[test]
fn only_one_urgent_mail_at_the_same_time() {
    for async_put in [true, false] {
        let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
        let put = |mail: Mail<()>| put_mail(&mailbox, mail, async_put);

        put(plain(DEFAULT_PRIORITY, "mail1"));
        put(plain(DEFAULT_PRIORITY, "mail2"));
        put(plain(DEFAULT_PRIORITY, "mail3"));
        assert!(mailbox.try_take_from_batch().unwrap().is_none());
        assert!(mailbox.create_batch());
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail1");

        // No urgent mail exists when a new one is put.
        put(urgent(DEFAULT_PRIORITY, "mailA"));
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mailA");
        put(urgent(DEFAULT_PRIORITY, "mailB"));
        assert_eq!(try_take_name(&mailbox), "mailB");
        put(urgent(DEFAULT_PRIORITY, "mailC"));
        assert_eq!(take_name(&mailbox), "mailC");

        put(plain(DEFAULT_PRIORITY, "mail4"));
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail2");
        assert_eq!(name(mailbox.try_take_from_batch().unwrap()), "mail3");
        assert!(mailbox.try_take_from_batch().unwrap().is_none());
        assert_eq!(try_take_name(&mailbox), "mail4");
    }
}

// ---- MailboxExecutorImplTest ----

/// A mailbox, its main executor and a processor over it, on the test thread.
struct ExecutorFixture {
    mailbox: Arc<TaskMailbox<()>>,
    executor: MailboxExecutor<()>,
    processor: MailboxProcessor<()>,
}

fn executor_fixture() -> ExecutorFixture {
    let mailbox = Arc::new(TaskMailbox::<()>::for_current_thread());
    ExecutorFixture {
        executor: MailboxExecutor::new(Arc::clone(&mailbox), DEFAULT_PRIORITY),
        processor: MailboxProcessor::new(Arc::clone(&mailbox)),
        mailbox,
    }
}

/// Records the thread that ran it, and fails when it runs twice.
#[derive(Clone, Default)]
struct TestRunnable(Arc<Mutex<Option<thread::ThreadId>>>);

impl TestRunnable {
    fn command(&self) -> koral_runtime::tasks::mailbox::MailCommand<()> {
        let executed_by = Arc::clone(&self.0);
        Box::new(move |_| {
            let mut executed_by = executed_by.lock().unwrap();
            assert!(
                executed_by.is_none(),
                "Runnable was already executed before"
            );
            *executed_by = Some(thread::current().id());
            Ok(())
        })
    }

    fn was_executed_by(&self) -> Option<thread::ThreadId> {
        *self.0.lock().unwrap()
    }
}

#[test]
fn executor_operations() {
    let fixture = executor_fixture();
    let was_executed = Arc::new(AtomicBool::new(false));
    let executor = fixture.executor.clone();
    let flag = Arc::clone(&was_executed);
    thread::spawn(move || {
        executor
            .execute_default(
                Box::new(move |_| {
                    flag.store(true, Ordering::SeqCst);
                    Ok(())
                }),
                "",
            )
            .unwrap();
    })
    .join()
    .unwrap();

    fixture
        .mailbox
        .take(DEFAULT_PRIORITY)
        .unwrap()
        .run(&mut ())
        .unwrap();
    assert!(was_executed.load(Ordering::SeqCst));
}

#[test]
fn a_deferrable_mail_is_not_run_by_yielding() {
    let fixture = executor_fixture();
    let local = fixture.processor.get_mailbox_executor(42);
    let executed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&executed);
    local
        .execute(
            MailOptions::deferrable(),
            Box::new(move |_| {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }),
            "deferrable mail",
        )
        .unwrap();
    assert!(!local.try_yield(&mut ()).unwrap());
    assert!(!executed.load(Ordering::SeqCst));
    assert!(!fixture.executor.try_yield(&mut ()).unwrap());
    assert!(!executed.load(Ordering::SeqCst));

    // The mailbox loop runs it.
    assert!(
        fixture
            .processor
            .run_mailbox_step(&mut (), &mut |_: &mut (), _: &MailboxController<()>| Ok(()))
            .unwrap()
    );
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn try_yield_ignoring_deferrable_runs_a_deferrable_mail() {
    let fixture = executor_fixture();
    let local = fixture.processor.get_mailbox_executor(42);
    let executed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&executed);
    local
        .execute(
            MailOptions::deferrable(),
            Box::new(move |_| {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }),
            "deferrable mail",
        )
        .unwrap();
    // The deferrable mail keeps its original priority, so it stays hidden from the executors
    // with a higher priority.
    assert!(
        !fixture
            .processor
            .get_mailbox_executor(43)
            .try_yield_ignoring_deferrable(&mut ())
            .unwrap()
    );
    assert!(!executed.load(Ordering::SeqCst));
    assert!(!local.try_yield(&mut ()).unwrap());
    assert!(!executed.load(Ordering::SeqCst));

    assert!(local.try_yield_ignoring_deferrable(&mut ()).unwrap());
    assert!(executed.load(Ordering::SeqCst));
}

#[test]
fn closing_the_processor_cancels_the_mails_left_and_stops_yielding() {
    let fixture = executor_fixture();
    let yield_run = TestRunnable::default();
    fixture
        .executor
        .execute_default(yield_run.command(), "yieldRun")
        .unwrap();
    let leftover = TestRunnable::default();
    let leftover_future: CompletableFuture<()> = {
        let executor = fixture.executor.clone();
        let command = leftover.command();
        thread::spawn(move || {
            executor
                .submit(move |context| command(context), "leftoverRun")
                .unwrap()
        })
        .join()
        .unwrap()
    };

    assert!(fixture.executor.try_yield(&mut ()).unwrap());
    assert_eq!(yield_run.was_executed_by(), Some(thread::current().id()));

    assert!(!leftover_future.is_done());

    fixture.processor.close();
    assert!(leftover_future.is_done());
    assert!(leftover_future.get().is_err());
    assert_eq!(leftover.was_executed_by(), None);

    // Yielding does not work after the close.
    assert!(fixture.executor.try_yield(&mut ()).is_err());
    assert!(fixture.executor.yield_now(&mut ()).is_err());
}

#[test]
fn try_yield_runs_a_mail_from_another_thread() {
    let fixture = executor_fixture();
    let runnable = TestRunnable::default();
    let executor = fixture.executor.clone();
    let command = runnable.command();
    thread::spawn(move || executor.execute_default(command, "testRunnable").unwrap())
        .join()
        .unwrap();
    assert!(fixture.executor.try_yield(&mut ()).unwrap());
    assert!(!fixture.executor.try_yield(&mut ()).unwrap());
    assert_eq!(runnable.was_executed_by(), Some(thread::current().id()));
}

#[test]
fn yield_waits_for_a_mail() {
    let fixture = executor_fixture();
    let runnable = TestRunnable::default();
    let executor = fixture.executor.clone();
    let command = runnable.command();
    let submit = thread::spawn(move || executor.execute_default(command, "testRunnable"));

    fixture.executor.yield_now(&mut ()).unwrap();
    submit.join().unwrap().unwrap();
    assert_eq!(runnable.was_executed_by(), Some(thread::current().id()));
}

#[test]
fn a_submitted_command_completes_its_future_and_a_failure_does_not_fail_the_task() {
    let fixture = executor_fixture();
    let ok = fixture.executor.submit(|_| Ok(7_u32), "ok").unwrap();
    let failing = fixture
        .executor
        .submit(|_| Err::<u32, OperatorError>("boom".into()), "failing")
        .unwrap();
    assert!(fixture.executor.try_yield(&mut ()).unwrap());
    assert!(fixture.executor.try_yield(&mut ()).unwrap());
    assert_eq!(ok.get().unwrap(), 7);
    assert_eq!(failing.get().unwrap_err().to_string(), "boom");
}

// ---- TaskMailboxProcessorTest ----

/// `MailboxThread`: a thread that creates the processor and runs its loop once started.
struct MailboxThread {
    processor: Arc<MailboxProcessor<()>>,
    start: mpsc::Sender<()>,
    handle: thread::JoinHandle<Result<(), String>>,
}

impl MailboxThread {
    fn spawn(mut action: impl MailboxDefaultAction<()> + Send + 'static) -> Self {
        let (processor_sender, processor_receiver) = mpsc::channel();
        let (start, can_run) = mpsc::channel();
        let handle = thread::spawn(move || {
            let processor = Arc::new(MailboxProcessor::<()>::for_current_thread());
            processor_sender.send(Arc::clone(&processor)).unwrap();
            can_run.recv().unwrap();
            processor
                .run_mailbox_loop(&mut (), &mut action)
                .map_err(|error| error.to_string())
        });
        Self {
            processor: processor_receiver.recv().unwrap(),
            start,
            handle,
        }
    }

    fn signal_start(&self) {
        self.start.send(()).unwrap();
    }

    fn started(action: impl MailboxDefaultAction<()> + Send + 'static) -> Self {
        let thread = Self::spawn(action);
        thread.signal_start();
        thread
    }

    fn join(self) -> Result<(), String> {
        self.handle.join().unwrap()
    }
}

fn completes_immediately(
    _: &mut (),
    controller: &MailboxController<()>,
) -> Result<(), OperatorError> {
    controller.all_actions_completed();
    Ok(())
}

#[test]
fn a_processor_that_is_not_open_rejects_mails() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    processor.prepare_close();
    assert!(
        processor
            .get_mailbox_executor(DEFAULT_PRIORITY)
            .execute_default(Box::new(|_| Ok(())), "dummy")
            .is_err()
    );
}

#[test]
fn a_failing_mail_fails_the_loop() {
    let processor = Arc::new(MailboxProcessor::<()>::for_current_thread());
    let submit = {
        let processor = Arc::clone(&processor);
        thread::spawn(move || {
            processor
                .get_main_mailbox_executor()
                .execute_default(
                    Box::new(|_| Err("Expected".into())),
                    "testSubmittingRunnableWithException",
                )
                .unwrap();
        })
    };
    let error = processor
        .run_mailbox_loop(&mut (), &mut |_: &mut (), _: &MailboxController<()>| Ok(()))
        .unwrap_err();
    assert!(error.to_string().contains("Expected"));
    submit.join().unwrap();
}

#[test]
fn shutdown_cancels_the_mails_left() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    let future = processor
        .get_mailbox_executor(DEFAULT_PRIORITY)
        .submit(|_| Ok(()), "testRunnableFuture")
        .unwrap();
    processor.prepare_close();

    assert!(
        processor
            .get_mailbox_executor(DEFAULT_PRIORITY)
            .execute_default(Box::new(|_| Ok(())), "dummy")
            .is_err()
    );
    assert!(!future.is_done());

    processor.close();
    assert!(future.is_done());
    assert!(future.get().is_err());
}

#[test]
fn run_default_action_and_mails() {
    let stop = Arc::new(AtomicBool::new(false));
    let counter = Arc::new(AtomicUsize::new(0));
    let thread = {
        let (stop, counter) = (Arc::clone(&stop), Arc::clone(&counter));
        MailboxThread::spawn(move |_: &mut (), controller: &MailboxController<()>| {
            counter.fetch_add(1, Ordering::SeqCst);
            if stop.load(Ordering::SeqCst) {
                controller.all_actions_completed();
            } else {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        })
    };
    thread.signal_start();
    let flag = Arc::clone(&stop);
    thread
        .processor
        .get_mailbox_executor(DEFAULT_PRIORITY)
        .execute_default(
            Box::new(move |_| {
                flag.store(true, Ordering::SeqCst);
                Ok(())
            }),
            "stop",
        )
        .unwrap();
    thread.join().unwrap();
    assert!(counter.load(Ordering::SeqCst) > 0);
}

#[test]
fn run_default_action() {
    const EXPECTED: usize = 3;
    let counter = Arc::new(AtomicUsize::new(0));
    let thread = {
        let counter = Arc::clone(&counter);
        MailboxThread::started(move |_: &mut (), controller: &MailboxController<()>| {
            if counter.fetch_add(1, Ordering::SeqCst) + 1 == EXPECTED {
                controller.all_actions_completed();
            }
            Ok(())
        })
    };
    thread.join().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), EXPECTED);
}

#[test]
fn signal_unavailable() {
    const BLOCK_AFTER: usize = 3;
    const TOTAL: usize = BLOCK_AFTER * 2;
    let counter = Arc::new(AtomicUsize::new(0));
    let (sender, receiver) = mpsc::channel();
    let thread = {
        let counter = Arc::clone(&counter);
        MailboxThread::started(move |_: &mut (), controller: &MailboxController<()>| {
            let count = counter.fetch_add(1, Ordering::SeqCst) + 1;
            if count == BLOCK_AFTER {
                sender.send(controller.suspend_default_action()).unwrap();
            } else if count == TOTAL {
                controller.all_actions_completed();
            }
            Ok(())
        })
    };
    let suspension = receiver.recv().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), BLOCK_AFTER);

    thread
        .processor
        .get_mailbox_executor(DEFAULT_PRIORITY)
        .execute_default(
            Box::new(move |_| {
                suspension.resume();
                Ok(())
            }),
            "resume",
        )
        .unwrap();
    thread.join().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), TOTAL);
}

#[test]
fn signal_unavailable_ping_pong() {
    const TOTAL_SWITCHES: usize = 10_000;
    type Slot = Arc<Mutex<Option<koral_runtime::tasks::mailbox::DefaultActionSuspension<()>>>>;
    let suspended: Slot = Arc::new(Mutex::new(None));
    let thread = {
        let suspended = Arc::clone(&suspended);
        let mut count = 0;
        MailboxThread::spawn(move |_: &mut (), controller: &MailboxController<()>| {
            // If this is violated, the default action ran while a suspension was assumed.
            let mut slot = suspended.lock().unwrap();
            assert!(slot.is_none());
            *slot = Some(controller.suspend_default_action());
            drop(slot);
            count += 1;
            if count == TOTAL_SWITCHES {
                controller.all_actions_completed();
            } else if count % 1000 == 0 {
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        })
    };
    let processor = Arc::clone(&thread.processor);
    let unblocker_stop = Arc::new(AtomicBool::new(false));
    let unblocker = {
        let (suspended, stop) = (Arc::clone(&suspended), Arc::clone(&unblocker_stop));
        thread::spawn(move || {
            let mut count = 0;
            while !stop.load(Ordering::SeqCst) {
                let resume = suspended.lock().unwrap().take();
                let executor = processor.get_mailbox_executor(DEFAULT_PRIORITY);
                match resume {
                    Some(resume) => executor
                        .execute_default(
                            Box::new(move |_| {
                                resume.resume();
                                Ok(())
                            }),
                            "resume",
                        )
                        .unwrap(),
                    None => {
                        // A rejected execution is ignored, as in Flink.
                        let _ = executor.execute_default(Box::new(|_| Ok(())), "dummy");
                    }
                }
                count += 1;
                if count % 5000 == 0 {
                    thread::sleep(Duration::from_millis(1));
                }
            }
        })
    };
    thread.signal_start();
    thread.join().unwrap();
    unblocker_stop.store(true, Ordering::SeqCst);
    unblocker.join().unwrap();
}

/// Closing, then completing, raises no error.
#[test]
fn cancel_after_close() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    processor.close();
    processor.all_actions_completed();
}

/// FLINK-14304: mails that newly spawn mails do not keep the default action from ever running.
#[test]
fn newly_spawned_mails_do_not_starve_the_default_action() {
    const EXPECTED: usize = 3;
    let counter = Arc::new(AtomicUsize::new(0));
    let thread = {
        let counter = Arc::clone(&counter);
        MailboxThread::spawn(move |_: &mut (), controller: &MailboxController<()>| {
            if counter.fetch_add(1, Ordering::SeqCst) + 1 == EXPECTED {
                controller.all_actions_completed();
            }
            Ok(())
        })
    };
    let executor = thread.processor.get_mailbox_executor(DEFAULT_PRIORITY);
    let index = Arc::new(AtomicUsize::new(0));

    fn blocking_mail(executor: MailboxExecutor<()>, index: Arc<AtomicUsize>) {
        let next = executor.clone();
        executor
            .execute_default(
                Box::new(move |_| {
                    index.fetch_add(1, Ordering::SeqCst);
                    blocking_mail(next.clone(), Arc::clone(&index));
                    Ok(())
                }),
                "Blocking mail",
            )
            .unwrap();
    }
    blocking_mail(executor, Arc::clone(&index));

    thread.signal_start();
    thread.join().unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), EXPECTED);
    assert_eq!(index.load(Ordering::SeqCst), EXPECTED);
}

#[test]
fn suspend_a_running_mailbox_loop() {
    let do_some_work = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let processor = Arc::new(MailboxProcessor::<()>::for_current_thread());

    let suspend = {
        let (processor, do_some_work, stop) = (
            Arc::clone(&processor),
            Arc::clone(&do_some_work),
            Arc::clone(&stop),
        );
        thread::spawn(move || {
            // The loop has started.
            while !do_some_work.load(Ordering::SeqCst) {
                thread::yield_now();
            }
            // Suspends the loop, then sends the command that would stop it.
            processor.suspend();
            let stop = Arc::clone(&stop);
            let _ = processor
                .get_mailbox_executor(DEFAULT_PRIORITY)
                .execute_default(
                    Box::new(move |_| {
                        stop.store(true, Ordering::SeqCst);
                        Ok(())
                    }),
                    "stop",
                );
        })
    };

    let mut action = {
        let (do_some_work, stop) = (Arc::clone(&do_some_work), Arc::clone(&stop));
        move |_: &mut (), controller: &MailboxController<()>| {
            do_some_work.store(true, Ordering::SeqCst);
            if stop.load(Ordering::SeqCst) {
                controller.all_actions_completed();
            }
            Ok(())
        }
    };
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    suspend.join().unwrap();

    // The loop was suspended before the stop command ran.
    assert!(!stop.load(Ordering::SeqCst));

    // Resumed, it runs the stop command that was in the queue.
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    assert!(!processor.is_mailbox_loop_running());
    assert!(stop.load(Ordering::SeqCst));
}

#[test]
fn the_loop_does_not_resume_after_all_actions_completed() {
    let started = Arc::new(AtomicBool::new(false));
    let processor = MailboxProcessor::<()>::for_current_thread();
    let flag = Arc::clone(&started);
    let mut action = move |_: &mut (), _: &MailboxController<()>| {
        flag.store(true, Ordering::SeqCst);
        Ok(())
    };

    // Completes the loop immediately after the start.
    processor.all_actions_completed();
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    assert!(!processor.is_mailbox_loop_running());
    assert!(!started.load(Ordering::SeqCst));

    // Nothing happens: the mailbox is permanently finished.
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    assert!(!started.load(Ordering::SeqCst));
}

#[test]
fn a_suspended_loop_resumes() {
    let started = Arc::new(AtomicBool::new(false));
    let processor = MailboxProcessor::<()>::for_current_thread();
    let flag = Arc::clone(&started);
    let mut action = move |_: &mut (), controller: &MailboxController<()>| {
        flag.store(true, Ordering::SeqCst);
        controller.all_actions_completed();
        Ok(())
    };

    // Suspends the loop immediately after the start.
    processor.suspend();
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    // The loop is not finished, but the job did not run because it was suspended.
    assert!(!started.load(Ordering::SeqCst));

    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    assert!(started.load(Ordering::SeqCst));
}

#[test]
fn a_default_action_that_completes_ends_the_loop() {
    let thread = MailboxThread::started(completes_immediately);
    thread.join().unwrap();
}

// ---- Beyond Flink's tests: a real context, and the paths the ported tests do not reach ----

/// A context that mails mutate, as the stream task is. The code that yields owns it, so it can
/// hand it to the mails it runs.
#[derive(Default)]
struct Counter {
    value: usize,
    log: Vec<&'static str>,
}

fn counter_mail(
    executor: &MailboxExecutor<Counter>,
    step: &'static str,
    amount: usize,
) -> Result<(), koral_runtime::tasks::mailbox::RejectedExecutionError> {
    executor.execute_default(
        Box::new(move |context: &mut Counter| {
            context.value += amount;
            context.log.push(step);
            Ok(())
        }),
        step,
    )
}

/// The caller of a long operation that must wait on a mail keeps its context and yields with
/// it; the operation itself is a function of the context, not a borrow of a part of it.
fn wait_until_value(
    executor: &MailboxExecutor<Counter>,
    context: &mut Counter,
    value: usize,
) -> Result<(), OperatorError> {
    while context.value < value {
        executor.yield_now(context)?;
    }
    Ok(())
}

#[test]
fn mails_mutate_the_context_the_yielding_code_owns() {
    let mailbox = Arc::new(TaskMailbox::<Counter>::for_current_thread());
    let executor = MailboxExecutor::new(Arc::clone(&mailbox), DEFAULT_PRIORITY);
    let mut context = Counter::default();
    let producer = {
        let executor = executor.clone();
        thread::spawn(move || {
            counter_mail(&executor, "first", 1).unwrap();
            counter_mail(&executor, "second", 2).unwrap();
        })
    };
    wait_until_value(&executor, &mut context, 3).unwrap();
    producer.join().unwrap();
    assert_eq!(context.value, 3);
    assert_eq!(context.log, vec!["first", "second"]);
}

#[test]
fn the_loop_runs_mails_and_the_default_action_against_one_context() {
    let processor = MailboxProcessor::<Counter>::for_current_thread();
    let executor = processor.get_main_mailbox_executor();
    counter_mail(&executor, "mail", 10).unwrap();
    let mut context = Counter::default();
    let mut action = |context: &mut Counter, controller: &MailboxController<Counter>| {
        context.value += 1;
        context.log.push("default action");
        if context.value >= 11 {
            controller.all_actions_completed();
        }
        Ok(())
    };
    processor
        .run_mailbox_loop(&mut context, &mut action)
        .unwrap();
    // The mail ran before the first default action; then the default action ended the loop.
    assert_eq!(context.log, vec!["mail", "default action"]);
    assert_eq!(context.value, 11);
}

#[test]
fn a_resume_of_a_replaced_suspension_does_nothing() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    let suspensions = Arc::new(Mutex::new(Vec::new()));
    let mut count = 0;
    let slot = Arc::clone(&suspensions);
    let mut action = move |_: &mut (), controller: &MailboxController<()>| {
        count += 1;
        slot.lock()
            .unwrap()
            .push(controller.suspend_default_action());
        if count == 2 {
            controller.all_actions_completed();
        }
        Ok(())
    };
    let executor = processor.get_main_mailbox_executor();

    // The first run suspends the default action; a mail from another thread resumes it.
    let resume_first = {
        let suspensions = Arc::clone(&suspensions);
        let executor = executor.clone();
        thread::spawn(move || {
            while suspensions.lock().unwrap().is_empty() {
                thread::yield_now();
            }
            let first = suspensions.lock().unwrap()[0].clone();
            executor
                .execute_default(
                    Box::new(move |_| {
                        first.resume();
                        Ok(())
                    }),
                    "resume first",
                )
                .unwrap();
        })
    };
    processor.run_mailbox_loop(&mut (), &mut action).unwrap();
    resume_first.join().unwrap();
    assert!(!processor.is_mailbox_loop_running());

    // The second suspension is the active one: resuming the first again must not resume it.
    let all = suspensions.lock().unwrap().clone();
    assert_eq!(all.len(), 2);
    assert!(!processor.is_default_action_available());
    all[0].resume();
    assert!(!processor.is_default_action_available());
    all[1].resume();
    assert!(processor.is_default_action_available());
}

#[test]
fn a_reported_throwable_fails_the_loop_and_a_closed_mailbox_rejects_it() {
    let processor = Arc::new(MailboxProcessor::<()>::for_current_thread());
    let reporter = {
        let processor = Arc::clone(&processor);
        thread::spawn(move || processor.report_throwable("reported".into()).unwrap())
    };
    let error = processor
        .run_mailbox_loop(&mut (), &mut |_: &mut (), _: &MailboxController<()>| Ok(()))
        .unwrap_err();
    assert_eq!(error.to_string(), "reported");
    reporter.join().unwrap();

    processor.close();
    assert!(processor.report_throwable("late".into()).is_err());
}

#[test]
fn a_single_loop_runs_a_mail_and_the_default_action() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    let ran = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&ran);
    processor
        .get_main_mailbox_executor()
        .execute_default(
            Box::new(move |_| {
                counter.fetch_add(10, Ordering::SeqCst);
                Ok(())
            }),
            "mail",
        )
        .unwrap();
    let counter = Arc::clone(&ran);
    let mut action = move |_: &mut (), _: &MailboxController<()>| {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    assert!(
        processor
            .run_single_mailbox_loop(&mut (), &mut action)
            .unwrap()
    );
    assert_eq!(ran.load(Ordering::SeqCst), 11);
}

#[test]
fn an_executor_should_interrupt_while_a_mail_waits() {
    let fixture = executor_fixture();
    assert!(!fixture.executor.should_interrupt());
    fixture
        .executor
        .execute_default(Box::new(|_| Ok(())), "mail")
        .unwrap();
    assert!(fixture.executor.should_interrupt());
    assert_eq!(fixture.mailbox.size(), 1);
    assert!(fixture.executor.try_yield(&mut ()).unwrap());
    assert!(!fixture.executor.should_interrupt());
    assert_eq!(fixture.mailbox.size(), 0);
}

#[test]
fn a_dropped_mail_runs_its_cancellation_and_a_run_mail_does_not() {
    let cancelled = Arc::new(AtomicUsize::new(0));
    let flag = Arc::clone(&cancelled);
    let dropped = Mail::<()>::new(Box::new(|_| Ok(())), DEFAULT_PRIORITY, "dropped").with_cancel(
        Box::new(move || {
            flag.fetch_add(1, Ordering::SeqCst);
        }),
    );
    dropped.try_cancel();
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);

    // A mail without a cancellation (Java: not a `Future`) does nothing when cancelled.
    plain(DEFAULT_PRIORITY, "plain").try_cancel();
}

#[test]
fn a_mail_with_a_cancel_runs_it_when_the_mailbox_drops_the_mail() {
    let processor = MailboxProcessor::<()>::for_current_thread();
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancelled);
    processor
        .get_main_mailbox_executor()
        .execute_with_cancel(
            MailOptions::options(),
            Box::new(|_| Ok(())),
            "mail",
            Box::new(move || flag.store(true, Ordering::SeqCst)),
        )
        .unwrap();
    processor.close();
    assert!(cancelled.load(Ordering::SeqCst));
}
