//! A planned leader handoff: before a leader stops on purpose (a restart, an update), it hands leadership to the
//! best other voter and waits until that one leads and this node follows it, so that writes go on without an
//! election's pause (timeouts of 2–4 s, then a vote round). An unplanned failure still takes an election.
use super::*;

/// What `Node::hand_off_leadership` waits for at most when a node stops on purpose (`murmur` on SIGTERM).
pub const HANDOFF_ON_STOP: Duration = Duration::from_secs(3);

impl Node {
    /// When this node leads: hands leadership to the best other voter and returns it once that one leads and this
    /// node follows it, serving (`serving`), all within `within`. The best: one that has every entry this leader
    /// has, before one that lags; among those the one that answers fastest now (the nearest). One that does not take
    /// over in its share of the time is passed over for the next. `Ok(None)`: this node does not lead (nothing to
    /// hand off). `NotConnected`: no other voter answers; `TimedOut`: none took over in time. Either way this node
    /// leads on, unless one took over later; stopping it then takes an election, as before.
    pub async fn hand_off_leadership(&self, within: Duration) -> Result<Option<u64>> {
        let deadline = Instant::now() + within;
        if self.leader() != Some(self.id()) {
            return Ok(None);
        }
        let (voters, last, matched) = {
            let metrics = self.0.raft.metrics();
            let m = metrics.borrow_watched();
            let voters: Vec<u64> = m
                .membership_config
                .membership()
                .voter_ids()
                .filter(|id| *id != self.id())
                .collect();
            let matched: BTreeMap<u64, u64> = voters
                .iter()
                .map(|id| {
                    let at = m
                        .replication
                        .as_ref()
                        .and_then(|r| r.get(id))
                        .and_then(|l| l.as_ref())
                        .map_or(0, |l| l.index);
                    (*id, at)
                })
                .collect();
            (voters, m.last_log_index.unwrap_or(0), matched)
        };
        // How fast each answers now, at most a quarter of the time.
        let ask = (within / 4).min(Duration::from_secs(1));
        let answers = join_all(voters.iter().map(|&id| async move {
            let link = self.0.links.get(id).ok()?;
            let sent = Instant::now();
            match timeout(ask, link.call_quietly::<_, ()>("ping", &())).await {
                Ok(Ok(())) => Some((id, sent.elapsed())),
                _ => None,
            }
        }))
        .await;
        let mut candidates: Vec<(u64, u64, Duration)> = answers
            .into_iter()
            .flatten()
            .map(|(id, rtt)| (id, last.saturating_sub(matched[&id]), rtt))
            .collect();
        candidates.sort_by_key(|(id, behind, rtt)| (*behind, *rtt, *id));
        if candidates.is_empty() {
            return Err(not_connected(
                "no other voter answers to take over leadership",
            ));
        }
        let count = candidates.len() as u32;
        for (i, (next, behind, rtt)) in candidates.into_iter().enumerate() {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            // Its share of the time left, so that one that does not take over leaves time for the next.
            let share = (deadline - now) / (count - i as u32).max(1);
            tracing::info!(
                next,
                behind,
                rtt_ms = rtt.as_millis() as u64,
                "handing leadership over"
            );
            if self.leader() == Some(self.id()) {
                self.0
                    .raft
                    .trigger()
                    .transfer_leader(next)
                    .await
                    .map_err(err)?;
            }
            let until =
                Instant::now() + share.min(deadline.saturating_duration_since(Instant::now()));
            while Instant::now() < until {
                if let Some(leader) = self.leader().filter(|l| *l != self.id())
                    && self.serving().serving
                {
                    return Ok(Some(leader));
                }
                sleep(Duration::from_millis(10)).await;
            }
            if let Some(leader) = self.leader().filter(|l| *l != self.id()) {
                // Another took over meanwhile, though this node does not follow it yet.
                return Ok(Some(leader));
            }
        }
        Err(timed_out(format!(
            "no other voter took over leadership within {} ms",
            within.as_millis()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

    // Synced writes through `node` until `stop`: each one's outcome (None: confirmed; else the error's kind) and
    // when it ended.
    type Outcome = (Option<std::io::ErrorKind>, Instant);
    fn writer(
        node: Node,
        base: u64,
        stop: Arc<AtomicBool>,
    ) -> tokio::task::JoinHandle<Vec<Outcome>> {
        tokio::spawn(async move {
            let mut out = Vec::new();
            let mut i = 0;
            while !stop.load(Relaxed) {
                let id = base + i;
                i += 1;
                let done = node
                    .execute_synced(
                        "INSERT INTO w(id) VALUES(?1)",
                        &[crate::Value::Integer(id as i64)],
                    )
                    .await;
                if let Err(e) = &done {
                    eprintln!("write {id} through {}: {e}", node.0.cfg.node.id);
                }
                out.push((done.err().map(|e| e.kind()), Instant::now()));
                sleep(Duration::from_millis(5)).await;
            }
            out
        })
    }

    // The longest time without a confirmed write, from `from` on.
    fn longest_gap(results: &[Outcome], from: Instant) -> Duration {
        let mut ok: Vec<Instant> = results
            .iter()
            .filter(|(e, at)| e.is_none() && *at >= from)
            .map(|(_, at)| *at)
            .collect();
        ok.sort();
        std::iter::once(from)
            .chain(ok)
            .collect::<Vec<_>>()
            .windows(2)
            .map(|w| w[1] - w[0])
            .max()
            .unwrap_or_default()
    }

    // Three voters under synced writes through every node; the leader restarts (stopped and started again), with
    // `handoff` before its stop or without. The writes through the other two: (failed, longest gap from the stop's
    // start), and the leader after.
    async fn leader_restart(handoff: bool) -> (usize, Duration, Option<u64>, u64) {
        let (_dir, leader, followers) = wan_cluster_configured(&["b", "c"], "").await;
        leader
            .execute_synced("CREATE TABLE w(id INTEGER PRIMARY KEY)", &[])
            .await
            .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let on_leader = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = followers
            .iter()
            .enumerate()
            .map(|(i, f)| writer(f.clone(), (i as u64 + 1) << 32, stop.clone()))
            .collect();
        let at_leader = writer(leader.clone(), 3 << 32, on_leader.clone());
        sleep(Duration::from_secs(1)).await;
        let began = Instant::now();
        let mut next = None;
        if handoff {
            next = leader.hand_off_leadership(HANDOFF_ON_STOP).await.unwrap();
            eprintln!("handed over to {next:?} in {:?}", began.elapsed());
        }
        // As a hub does: it stops taking requests, then its node stops; it starts again.
        on_leader.store(true, Relaxed);
        let _ = at_leader.await.unwrap();
        let mut cfg = leader.0.cfg.clone();
        cfg.node.listen = leader.0.peer.addr;
        leader.stop().await.unwrap();
        sleep(Duration::from_millis(500)).await;
        let back = Node::start(cfg).await.unwrap();
        sleep(Duration::from_secs(2)).await;
        stop.store(true, Relaxed);
        let mut results = Vec::new();
        for w in writers {
            results.extend(w.await.unwrap());
        }
        let failed = results.iter().filter(|(e, _)| e.is_some()).count();
        let unknown = results
            .iter()
            .filter(|(e, _)| *e == Some(std::io::ErrorKind::TimedOut))
            .count() as u64;
        let gap = longest_gap(&results, began);
        let after = back.leader();
        let written = results.iter().filter(|(e, _)| e.is_none()).count() as u64;
        // Every confirmed write is there, on the node that came back too; besides them at most those whose outcome
        // is unknown (TimedOut: they may have run).
        back.read_barrier().await.unwrap();
        let rows: i64 = back
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM synchronized.w WHERE id < (3 << 32)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            (written..=written + unknown).contains(&(rows as u64)),
            "{rows} rows, {written} confirmed, {unknown} unknown"
        );
        assert!(
            next.is_none() || after == next,
            "the leader after: {after:?}, handed to {next:?}"
        );
        for n in followers.iter().chain([&back]) {
            n.stop().await.unwrap();
        }
        (failed, gap, after, written)
    }

    // A leader restarted on purpose hands over first: writes through the others go on, none fails, and none waits
    // for an election; it comes back as a follower of the one it handed to. Without the handoff, the same restart
    // leaves writes waiting for the election (measured, not asserted: that is what the handoff removes).
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn a_leader_restarted_after_a_handoff_stalls_and_fails_no_write() {
        let (failed, gap, after, written) = leader_restart(true).await;
        eprintln!(
            "with handoff: {written} writes, {failed} failed, longest gap {gap:?}, leader after {after:?}"
        );
        assert_eq!(failed, 0);
        assert!(gap < Duration::from_secs(1), "{gap:?}");
        let (failed, gap, _, written) = leader_restart(false).await;
        eprintln!("without: {written} writes, {failed} failed, longest gap {gap:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_a_leader_hands_over_and_a_lone_voter_says_it_cannot() {
        let (_dir, leader, followers) = wan_cluster_configured(&["b", "c"], "").await;
        assert_eq!(
            followers[0]
                .hand_off_leadership(HANDOFF_ON_STOP)
                .await
                .unwrap(),
            None
        );
        for f in &followers {
            f.stop().await.unwrap();
        }
        let started = Instant::now();
        let e = leader
            .hand_off_leadership(Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::NotConnected, "{e}");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(leader.leader(), Some(leader.id()));
        leader.stop().await.unwrap();
    }
}
