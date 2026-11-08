//! A Tokio runtime for the reader's fetcher tasks.
#![allow(dead_code)]

/// A runtime that does not wait for its tasks when dropped, so that a failing test fails instead
/// of hanging on fetcher threads that no one closed.
pub struct TestRuntime(Option<tokio::runtime::Runtime>);

impl TestRuntime {
    pub fn new() -> Self {
        Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap(),
        ))
    }
}

impl std::ops::Deref for TestRuntime {
    type Target = tokio::runtime::Runtime;

    fn deref(&self) -> &tokio::runtime::Runtime {
        self.0
            .as_ref()
            .expect("the runtime is present until it is dropped")
    }
}

impl Drop for TestRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}
