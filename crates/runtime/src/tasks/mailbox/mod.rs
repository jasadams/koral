//! Flink's `streaming.runtime.tasks.mailbox`: the task thread's mailbox, its executor and the
//! loop that runs the default action between mails.

mod mail;
mod mailbox_default_action;
mod mailbox_executor;
mod mailbox_processor;
mod task_mailbox;

pub use mail::{Mail, MailCommand, MailOptions};
pub use mailbox_default_action::MailboxDefaultAction;
pub use mailbox_executor::{MailboxExecutor, RejectedExecutionError};
pub use mailbox_processor::{DefaultActionSuspension, MailboxController, MailboxProcessor};
pub use task_mailbox::{MAX_PRIORITY, MIN_PRIORITY, MailboxClosedError, MailboxState, TaskMailbox};
