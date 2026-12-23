//! How much database work of queries runs at once.
//!
//! Work beyond a limit waits without a thread, without a lock and without a database. Three rules keep nodes from
//! waiting for each other:
//! - What this node asks for itself and what it answers for others have separate limits.
//! - A slot and its thread are held for work on a database only, never while a member or a receiver is waited for.
//! - Writes, Raft and repair take no slot of a query, and a query cannot take all blocking threads (`MOST`).
use crate::{Result, err};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The most queries at once, own and answered ones each: both together leave half of Tokio's 512 blocking threads to
/// everything else.
pub(crate) const MOST: usize = 128;

#[derive(Clone)]
pub(crate) struct Limit(Arc<Semaphore>);

impl Limit {
    pub fn new(at_once: usize) -> Self {
        Self(Arc::new(Semaphore::new(at_once)))
    }

    /// The next free slot, in the order asked. A caller that gives up leaves the queue.
    pub async fn slot(&self) -> OwnedSemaphorePermit {
        let permit = self.0.clone().acquire_owned().await;
        permit.expect("a limit is never closed")
    }

    /// A slot if one is free now.
    pub fn try_slot(&self) -> Option<OwnedSemaphorePermit> {
        self.0.clone().try_acquire_owned().ok()
    }

    /// `work` on a blocking thread, once there is a slot. Work under way keeps its slot to its end, also when the
    /// caller has gone.
    pub async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let slot = self.slot().await;
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            work()
        })
        .await
        .map_err(err)?
    }

    #[cfg(test)]
    pub fn free(&self) -> usize {
        self.0.available_permits()
    }
}

/// How many queries at once when the config does not say: twice the cores this process may use (a CPU quota counts),
/// at least 8, as a query may also wait for the disk, and at most `MOST`.
pub(crate) fn default_queries() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    (2 * cores).clamp(8, MOST)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_waiter_that_gives_up_leaves_no_slot_taken() {
        let limit = Limit::new(1);
        let held = limit.slot().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), limit.run(|| Ok(())))
                .await
                .is_err()
        );
        drop(held);
        assert_eq!(limit.free(), 1);
        limit.run(|| Ok(())).await.unwrap();
        assert_eq!(limit.free(), 1);
    }

    #[tokio::test]
    async fn work_under_way_keeps_its_slot_when_its_caller_goes() {
        let limit = Limit::new(1);
        let (go, wait) = std::sync::mpsc::channel::<()>();
        let work = limit.run(move || wait.recv().map_err(err));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), work)
                .await
                .is_err()
        );
        assert_eq!(limit.free(), 0);
        go.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), limit.run(|| Ok(())))
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn the_default_leaves_threads_to_everything_else() {
        assert!((8..=MOST).contains(&default_queries()));
    }
}
