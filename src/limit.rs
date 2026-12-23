//! How much database work of queries runs at once.
//!
//! Work beyond a limit waits without a thread, without a lock and without a database. Three rules keep nodes from
//! waiting for each other:
//! - What this node asks for itself and what it answers for others have separate limits.
//! - A slot is held for work on a database only, never while another member is waited for.
//! - Writes, Raft and repair take no slot of either.
use crate::{Result, err};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc::Sender, mpsc::error::TrySendError};

#[derive(Clone)]
pub(crate) struct Limit(Arc<Semaphore>);

/// A place under a `Limit`, given back when dropped.
pub(crate) struct Slot {
    limit: Limit,
    permit: Option<OwnedSemaphorePermit>,
}

impl Limit {
    pub fn new(at_once: usize) -> Self {
        Self(Arc::new(Semaphore::new(at_once)))
    }

    /// The next free slot, in the order asked. A caller that gives up leaves the queue.
    pub async fn slot(&self) -> Slot {
        Slot {
            limit: self.clone(),
            permit: Some(self.permit().await),
        }
    }

    async fn permit(&self) -> OwnedSemaphorePermit {
        let permit = self.0.clone().acquire_owned().await;
        permit.expect("a limit is never closed")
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

impl Slot {
    /// Send from a blocking thread. While the receiver is behind, others may have the slot.
    pub fn send<T>(&mut self, to: &Sender<T>, item: T) -> Result<()> {
        match to.try_send(item) {
            Ok(()) => Ok(()),
            Err(TrySendError::Closed(_)) => Err(err("the query was given up")),
            Err(TrySendError::Full(item)) => {
                self.permit = None;
                to.blocking_send(item).map_err(err)?;
                let runtime = tokio::runtime::Handle::current();
                self.permit = Some(runtime.block_on(self.limit.permit()));
                Ok(())
            }
        }
    }
}

/// How many queries at once when the config does not say: twice the cores this process may use (a CPU quota counts),
/// at least 8, as a query may also wait for the disk.
pub(crate) fn default_queries() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    (2 * cores).max(8)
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

    #[tokio::test]
    async fn a_slow_receiver_does_not_keep_the_slot() {
        let limit = Limit::new(1);
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let mut slot = limit.slot().await;
        let sender = tokio::task::spawn_blocking(move || {
            for n in 0..3 {
                slot.send(&tx, n)?;
            }
            Ok::<_, std::io::Error>(())
        });
        // Nobody receives yet: the one slot is there for somebody else.
        tokio::time::timeout(Duration::from_secs(5), limit.run(|| Ok(())))
            .await
            .unwrap()
            .unwrap();
        for n in 0..3 {
            assert_eq!(rx.recv().await, Some(n));
        }
        sender.await.unwrap().unwrap();
        assert_eq!(limit.free(), 1);
    }
}
