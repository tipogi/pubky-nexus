use std::sync::Arc;

use nexus_common::WatcherConfig;
use tokio::sync::{Semaphore, SemaphorePermit};

/// The cap on how many writers the watcher's key-based runs and its retry processor have at
/// once, however many runs are going: a writer is a user whose batch is being handled, or a
/// retried event. It bounds the load they put on the Neo4j and Redis pools; it is not a
/// count of connections, since one writer may hold more than one. See
/// [`WatcherConfig::write_permits`](nexus_common::WatcherConfig::write_permits).
///
/// One is built per process and shared: a key-based run takes a permit for each user with
/// new events, for the events their pass handles, and the retry processor one per event.
/// The batch read of the primary homeserver takes none.
#[derive(Debug, Clone)]
pub struct WritePermits(Arc<Semaphore>);

/// A permit of [`WritePermits`], given back when dropped.
#[must_use = "the permit is given back as soon as this is dropped"]
pub struct WritePermit<'a>(#[allow(dead_code)] Option<SemaphorePermit<'a>>);

impl WritePermits {
    /// A cap of `permits` writers at once, at least one.
    pub fn new(permits: usize) -> Self {
        Self(Arc::new(Semaphore::new(permits.max(1))))
    }

    /// The cap `config` asks for.
    pub fn from_config(config: &WatcherConfig) -> Self {
        Self::new(usize::from(config.write_permits))
    }

    /// Waits for a permit, in the order the waiters asked.
    pub async fn acquire(&self) -> WritePermit<'_> {
        // Acquiring fails only on a closed semaphore, and this one is never closed
        WritePermit(self.0.acquire().await.ok())
    }
}
