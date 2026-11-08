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
// Modified for Koral from flink-core core/fs/{RecoverableWriter,RecoverableFsDataOutputStream}.java
// at c48b1f1746dfd8d38858fd35468f5ab90797513d.

//! Flink `RecoverableWriter`, `RecoverableFsDataOutputStream` and its `Committer`, with the
//! `ResumeRecoverable` and `CommitRecoverable` markers: a writer whose open output can be
//! persisted, resumed after a failure and committed atomically.

use super::Path;
use super::file_io::FsOutputStream;
use crate::io::SimpleVersionedSerializer;
use std::any::Any;
use std::fmt::Debug;
use std::io;
use std::sync::Arc;

/// Flink `RecoverableWriter.CommitRecoverable`: what finishing a write needs.
///
/// Java's marker interface has no members; `as_any` is Java's `instanceof` and cast, which a
/// writer uses to recognise its own recoverables.
pub trait CommitRecoverable: Send + Sync + Debug {
    /// The recoverable as `Any`, for a writer to downcast to its own type.
    fn as_any(&self) -> &dyn Any;

    /// Java's `equals`: whether `other` is the same recoverable of the same writer.
    fn equals(&self, other: &dyn CommitRecoverable) -> bool;
}

/// Flink `RecoverableWriter.ResumeRecoverable`: what resuming an open write needs, which is
/// also enough to finish it.
pub trait ResumeRecoverable: CommitRecoverable {}

/// The serializer a [`RecoverableWriter`] gives for its commit recoverables.
pub type CommitRecoverableSerializer =
    Arc<dyn SimpleVersionedSerializer<Arc<dyn CommitRecoverable>> + Send + Sync>;

/// The serializer a [`RecoverableWriter`] gives for its resume recoverables.
pub type ResumeRecoverableSerializer =
    Arc<dyn SimpleVersionedSerializer<Arc<dyn ResumeRecoverable>> + Send + Sync>;

/// Flink `RecoverableFsDataOutputStream.Committer`: publishes a closed write. Flink nests it
/// in the stream class; here it has its own name because `Committer` is the sink contract's.
pub trait RecoverableCommitter: Send {
    /// `commit`: publishes the file.
    fn commit(&self) -> io::Result<()>;

    /// `commitAfterRecovery`: publishes the file after a failure, accepting that the commit
    /// may already have happened.
    fn commit_after_recovery(&self) -> io::Result<()>;

    /// `getRecoverable`.
    fn get_recoverable(&self) -> Arc<dyn CommitRecoverable>;
}

/// Flink `RecoverableFsDataOutputStream`: an output stream whose state can be persisted and
/// resumed, and that can be closed for an atomic commit.
///
/// Flink's `close` and `closeForCommit` end the stream; both take the stream by value here, so
/// a write after either is not expressible, where Flink throws.
pub trait RecoverableFsDataOutputStream: FsOutputStream {
    /// `persist`: flushes and syncs, and returns what resuming from this point needs.
    fn persist(&mut self) -> io::Result<Arc<dyn ResumeRecoverable>>;

    /// `closeForCommit`: closes the stream and returns the committer that publishes the file.
    fn close_for_commit(self: Box<Self>) -> io::Result<Box<dyn RecoverableCommitter>>;
}

/// Flink `RecoverableWriter`.
pub trait RecoverableWriter: Send + Sync {
    /// `open`: a stream writing to a new file at `path`.
    fn open(&self, path: &Path) -> io::Result<Box<dyn RecoverableFsDataOutputStream>>;

    /// `recover`: reopens a stream at the point `resumable` was persisted. Panics for a
    /// recoverable of another writer, where Java throws `IllegalArgumentException`.
    fn recover(
        &self,
        resumable: &dyn ResumeRecoverable,
    ) -> io::Result<Box<dyn RecoverableFsDataOutputStream>>;

    /// `requiresCleanupOfRecoverableState`.
    fn requires_cleanup_of_recoverable_state(&self) -> bool;

    /// `cleanupRecoverableState`.
    fn cleanup_recoverable_state(&self, resumable: &dyn ResumeRecoverable) -> io::Result<bool>;

    /// `recoverForCommit`: a committer for a recoverable. Panics for a recoverable of another
    /// writer, where Java throws `IllegalArgumentException`.
    fn recover_for_commit(
        &self,
        resumable: &dyn CommitRecoverable,
    ) -> io::Result<Box<dyn RecoverableCommitter>>;

    /// `getCommitRecoverableSerializer`.
    fn get_commit_recoverable_serializer(&self) -> CommitRecoverableSerializer;

    /// `getResumeRecoverableSerializer`.
    fn get_resume_recoverable_serializer(&self) -> ResumeRecoverableSerializer;

    /// `supportsResume`.
    fn supports_resume(&self) -> bool;
}
