//! Waiting on a future from the task thread, without a runtime.
//!
//! Flink's `SourceReader.close()` blocks; a Rust reader's close is a future. The task thread
//! drives it with this and the waker of the thread (Rust-forced: no blocking close in the
//! connector contract).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Polls `future` on the calling thread until it completes or `timeout` passes. Returns
/// whether it completed. A spurious wake-up only polls again.
pub fn block_on_with_timeout(
    mut future: Pin<&mut dyn Future<Output = ()>>,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(()) = future.as_mut().poll(&mut context) {
            return true;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        thread::park_timeout(deadline - now);
    }
}

/// The closer a source operator gets: drives the reader's close to completion on this thread,
/// for at most `timeout`.
pub fn blocking_reader_closer(timeout: Duration) -> super::operator::ReaderCloser {
    std::rc::Rc::new(move |mut closing: Pin<Box<dyn Future<Output = ()> + '_>>| {
        block_on_with_timeout(closing.as_mut(), timeout);
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn a_ready_future_completes_at_once() {
        let mut ready = pin!(std::future::ready(()));
        assert!(block_on_with_timeout(
            ready.as_mut(),
            Duration::from_secs(5)
        ));
    }

    #[test]
    fn a_pending_future_times_out() {
        let mut pending = pin!(std::future::pending::<()>());
        let start = Instant::now();
        assert!(!block_on_with_timeout(
            pending.as_mut(),
            Duration::from_millis(50)
        ));
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    struct Flag(Arc<AtomicBool>, Arc<std::sync::Mutex<Option<Waker>>>);

    impl Future for Flag {
        type Output = ();
        fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
            if self.0.load(Ordering::SeqCst) {
                return Poll::Ready(());
            }
            *self.1.lock().unwrap() = Some(context.waker().clone());
            Poll::Pending
        }
    }

    #[test]
    fn a_wake_from_another_thread_completes_the_future_before_the_timeout() {
        let flag = Arc::new(AtomicBool::new(false));
        let waker = Arc::new(std::sync::Mutex::new(None));
        let mut future = pin!(Flag(Arc::clone(&flag), Arc::clone(&waker)));
        let setter = {
            let (flag, waker) = (Arc::clone(&flag), Arc::clone(&waker));
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                flag.store(true, Ordering::SeqCst);
                if let Some(waker) = waker.lock().unwrap().take() {
                    waker.wake();
                }
            })
        };
        let start = Instant::now();
        assert!(block_on_with_timeout(
            future.as_mut(),
            Duration::from_secs(10)
        ));
        assert!(start.elapsed() < Duration::from_secs(5));
        setter.join().unwrap();
    }
}
