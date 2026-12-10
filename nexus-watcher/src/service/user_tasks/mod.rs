//! Shape (b) of per-user reads: every planned user is read by a long-lived task of their own,
//! and a supervisor keeps the set of tasks in step with the graph. A prototype that replaces
//! the key-based runner's periodic task, see [`UserTaskSupervisor`].

mod counters;
mod supervisor;
mod user_task;

pub use supervisor::UserTaskSupervisor;
