//! Per-lane dispatch. The durable spread row remains authoritative until its last
//! required acknowledgement. The disk-backed scratch index contains only slots,
//! placement and sizes; a slow peer never owns a waiting payload or a waiting task.
use super::*;
use rusqlite::params;

#[derive(serde::Serialize, serde::Deserialize)]
struct Placement {
    row: Record,
    known: Option<Vec<u64>>,
    dest: Vec<u64>,
    deps: Vec<u64>,
}
struct Page {
    peer: u64,
    slots: Vec<i64>,
    records: Vec<(i64, Record)>,
}
struct Replies {
    peer: u64,
    rows: Vec<(i64, Result<CopyAck>)>,
}
enum Feedback {
    Copied(Replies),
    Finished { slots: Vec<i64>, retry: bool },
}
struct Planner {
    finishing: usize,
    db: Connection,
    cache: BTreeMap<i64, Record>,
    cache_bytes: usize,
    reader: Target,
    peers: BTreeSet<u64>,
    busy: BTreeMap<u64, usize>,
    scan: Option<Cursor>,
    tail: Cursor,
}
type Completed = (i64, Record, (Vec<u64>, Vec<u64>), bool);
struct Step {
    pages: Vec<Page>,
    complete: Vec<Completed>,
    retry: Vec<i64>,
    more: bool,
    roster: Arc<Roster>,
    live: Vec<u64>,
}
impl Planner {
    fn open(reader: Target) -> Result<Self> {
        // An unnamed SQLite database is unlinked automatically, even on a crash.
        // Bound its page cache; restarting simply scans the real durable queue.
        let db = Connection::open("").map_err(err)?;
        db.execute_batch("PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF; PRAGMA cache_size=-2048;
            CREATE TABLE item(slot INTEGER PRIMARY KEY,placement BLOB NOT NULL,remaining INTEGER NOT NULL,stored INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0,revisit INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX finished ON item(slot) WHERE remaining=0;
            CREATE TABLE ready(seq INTEGER PRIMARY KEY,peer INTEGER NOT NULL,slot INTEGER NOT NULL,budget INTEGER NOT NULL);\n            CREATE INDEX ready_fifo ON ready(peer,seq);").map_err(err)?;
        Ok(Self {
            db,
            finishing: 0,
            cache: Default::default(),
            cache_bytes: 0,
            reader,
            peers: Default::default(),
            busy: Default::default(),
            scan: Some(Cursor::default()),
            tail: Cursor::default(),
        })
    }
    fn restart_from_dirty(&mut self, lane: Lane) {
        let first = self.reader.take_dirty(lane);
        let from = self.scan.unwrap_or(self.tail);
        self.scan = Some(Cursor {
            old: from.old.min(first.old),
            append: from.append.min(first.append),
        });
    }
    fn stage(
        &mut self,
        node: &Node,
        rows: Vec<(i64, Record)>,
        live: &[u64],
        roster: &Roster,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for (slot, row) in rows {
            let (dest, deps) = node.holders_and_dependencies(&row, live, roster);
            // Placement history is not a receipt. Repairs offer metadata to
            // every live destination; a stored version needs no payload.
            let peers: Vec<_> = dest.iter().copied().filter(|&p| p != node.id()).collect();
            let budget = row.wire_budget() as i64;
            let mut header = row.clone();
            header.row.value.clear();
            header.row.blob = None;
            let placement = Placement {
                row: header,
                known: row.known_holders.clone(),
                dest,
                deps,
            };
            if tx
                .prepare_cached(
                    "INSERT OR IGNORE INTO item(slot,placement,remaining) VALUES(?,?,?)",
                )
                .map_err(err)?
                .execute(params![
                    slot,
                    crate::codec::to_vec(&placement)?,
                    peers.len() as i64
                ])
                .map_err(err)?
                == 0
            {
                tx.prepare_cached("UPDATE item SET revisit=1 WHERE slot=?")
                    .map_err(err)?
                    .execute([slot])
                    .map_err(err)?;
                continue;
            }
            if budget <= 1 << 20 {
                while self.cache_bytes + budget as usize > 2 << 20 {
                    if let Some((_, old)) = self.cache.pop_first() {
                        self.cache_bytes -= old.wire_budget();
                    } else {
                        break;
                    }
                }
                self.cache_bytes += budget as usize;
                self.cache.insert(slot, row);
            }
            for peer in peers {
                tx.prepare_cached("INSERT INTO ready(peer,slot,budget) VALUES(?,?,?)")
                    .map_err(err)?
                    .execute(params![peer as i64, slot, budget])
                    .map_err(err)?;
                self.peers.insert(peer);
            }
        }
        tx.commit().map_err(err)
    }
    fn accept(
        &mut self,
        node: &Node,
        lane: Lane,
        live: &[u64],
        roster: &Roster,
        reply: Replies,
    ) -> Result<()> {
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for (slot, result) in reply.rows {
            if result.is_err()
                && let Some((_, row)) = self.reader.pending_slots(&[slot], lane)?.pop()
            {
                let bytes: Vec<u8> = tx
                    .prepare_cached("SELECT placement FROM item WHERE slot=?")
                    .map_err(err)?
                    .query_row([slot], |r| r.get(0))
                    .map_err(err)?;
                let placement: Placement = crate::codec::from_slice(&bytes)?;
                if row.deleted == placement.row.deleted
                    && row.known_holders == placement.known
                    && node.holders_and_dependencies(&row, live, roster)
                        == (placement.dest, placement.deps)
                {
                    // Keep successful acknowledgements for other homes; only the
                    // missing peer goes back to the tail of its delivery window.
                    tx.prepare_cached("INSERT INTO ready(peer,slot,budget) VALUES(?,?,?)")
                        .map_err(err)?
                        .execute(params![reply.peer as i64, slot, row.wire_budget() as i64])
                        .map_err(err)?;
                    self.peers.insert(reply.peer);
                    continue;
                }
            }
            tx.prepare_cached("UPDATE item SET remaining=remaining-1,stored=stored OR ?2,failed=failed OR ?3 WHERE slot=?1").map_err(err)?
                .execute(params![slot,matches!(result,Ok(CopyAck::Stored)),result.is_err()]).map_err(err)?;
        }
        tx.commit().map_err(err)?;
        *self.busy.get_mut(&reply.peer).expect("active peer") -= 1;
        Ok(())
    }
    fn take(&mut self, peer: u64, lane: Lane) -> Result<Option<Page>> {
        let mut slots = Vec::new();
        let mut through = 0i64;
        let mut bytes = 0;
        let tx = self.db.unchecked_transaction().map_err(err)?;
        {
            let mut q = tx
                .prepare_cached(
                    "SELECT slot,budget,seq FROM ready WHERE peer=? ORDER BY seq LIMIT ?",
                )
                .map_err(err)?;
            let mut rows = q
                .query(params![peer as i64, PARITY_PAGE as i64])
                .map_err(err)?;
            while let Some(row) = rows.next().map_err(err)? {
                let size: i64 = row.get(1).map_err(err)?;
                if !slots.is_empty() && bytes + size > 1 << 20 {
                    break;
                }
                slots.push(row.get(0).map_err(err)?);
                bytes += size;
                through = row.get(2).map_err(err)?;
            }
        }
        if slots.is_empty() {
            return Ok(None);
        }
        let uncached = slots
            .iter()
            .copied()
            .filter(|s| !self.cache.contains_key(s))
            .collect::<Vec<_>>();
        let mut records = self.reader.pending_slots(&uncached, lane)?;
        records.extend(
            slots
                .iter()
                .filter_map(|slot| self.cache.get(slot).map(|r| (*slot, r.clone()))),
        );
        records.sort_unstable_by_key(|r| r.0);
        tx.prepare_cached("DELETE FROM ready WHERE peer=? AND seq<=?")
            .map_err(err)?
            .execute(params![peer as i64, through])
            .map_err(err)?;
        tx.commit().map_err(err)?;
        *self.busy.entry(peer).or_default() += 1;
        Ok(Some(Page {
            peer,
            slots,
            records,
        }))
    }
    fn step(
        &mut self,
        node: &Node,
        lane: Lane,
        replies: Vec<Feedback>,
        mut retry: Vec<i64>,
        wake: bool,
    ) -> Result<Step> {
        let roster = node.0.links.store.roster();
        let live = node.live_in(&roster);
        if wake {
            self.restart_from_dirty(lane);
        }
        for reply in replies {
            match reply {
                Feedback::Copied(r) => self.accept(node, lane, &live, &roster, r)?,
                Feedback::Finished {
                    slots,
                    retry: failed,
                } => {
                    self.finishing -= 1;
                    let tx = self.db.unchecked_transaction().map_err(err)?;
                    for slot in slots {
                        let revisit: bool = tx
                            .prepare_cached("DELETE FROM item WHERE slot=? RETURNING revisit")
                            .map_err(err)?
                            .query_row([slot], |r| r.get(0))
                            .map_err(err)?;
                        if failed || revisit {
                            retry.push(slot);
                        }
                    }
                    tx.commit().map_err(err)?;
                }
            }
        }
        if !retry.is_empty() {
            self.stage(
                node,
                self.reader.pending_slots(&retry, lane)?,
                &live,
                &roster,
            )?;
            retry.clear();
        }
        if let Some(cursor) = self.scan {
            let (rows, more) = self.reader.batch_page(cursor, PARITY_PAGE, Some(lane))?;
            let mut at = cursor;
            if let Some((last, _)) = rows.last() {
                at.pass(*last);
                self.tail.old = self.tail.old.max(at.old);
                self.tail.append = self.tail.append.max(at.append);
            }
            self.scan = (more && !rows.is_empty()).then_some(at);
            self.stage(node, rows, &live, &roster)?;
        }
        // Match receipts to the exact queue version and placement before dropping
        // it. An intervening tombstone, repair delta or membership change replans
        // only that slot. Multiple homes complete independently on the wire.
        let done=self.db.prepare_cached("SELECT slot,placement,stored,failed FROM item WHERE remaining=0 ORDER BY slot LIMIT ?").map_err(err)?
            .query_map([if self.finishing<2 {PARITY_COMMIT_ROWS as i64}else{0}],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,bool>(2)?,r.get::<_,bool>(3)?))).map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>().map_err(err)?;
        let slots: Vec<_> = done.iter().map(|v| v.0).collect();
        let mut complete = Vec::new();
        let tx = self.db.unchecked_transaction().map_err(err)?;
        for (slot, bytes, stored, failed) in done {
            let Placement {
                mut row,
                known,
                dest,
                deps,
            } = crate::codec::from_slice(&bytes)?;
            row.known_holders = known;
            if let Some(old) = self.cache.remove(&slot) {
                self.cache_bytes -= old.wire_budget();
            }
            if !failed
                && node.holders_and_dependencies(&row, &live, &roster)
                    == (dest.clone(), deps.clone())
            {
                complete.push((slot, row, (dest, deps), stored));
                tx.prepare_cached("UPDATE item SET remaining=-1 WHERE slot=?")
                    .map_err(err)?
                    .execute([slot])
                    .map_err(err)?;
                continue;
            } else {
                retry.push(slot);
            }
            tx.prepare_cached("DELETE FROM item WHERE slot=?")
                .map_err(err)?
                .execute([slot])
                .map_err(err)?;
        }
        tx.commit().map_err(err)?;
        let mut pages = Vec::new();
        let limit = if lane == Lane::Fresh {
            PARITY_IN_FLIGHT
        } else {
            PARITY_IN_FLIGHT * 2
        };
        for peer in self.peers.clone() {
            while self.busy.get(&peer).copied().unwrap_or(0) < limit {
                let Some(page) = self.take(peer, lane)? else {
                    self.peers.remove(&peer);
                    break;
                };
                pages.push(page);
            }
        }
        self.finishing += usize::from(!complete.is_empty());
        Ok(Step {
            pages,
            complete,
            retry,
            more: self.scan.is_some() || slots.len() == PARITY_COMMIT_ROWS,
            roster,
            live,
        })
    }
}
impl Node {
    /// Whether this node has the newest member list it has heard of, waiting up to five seconds for it.
    async fn newer_roster_arrives(&self) -> bool {
        let store = &self.0.links.store;
        let started = Instant::now();
        while store.newer_than(store.roster().version()).is_some() {
            if started.elapsed() >= Duration::from_secs(5) {
                return false;
            }
            sleep(Duration::from_millis(100)).await;
        }
        true
    }
    async fn finish_parity_page(
        &self,
        lane: Lane,
        rows: Vec<Completed>,
        roster: Arc<Roster>,
        live: Vec<u64>,
    ) -> Result<bool> {
        // A receiver that named newer members judged these copies by them: an acknowledgement of a removed node
        // must not stand in for that of its successor. Deliver again once this node has the list too, and not
        // before: while the list cannot be fetched, deliveries would only repeat.
        if self.0.links.store.newer_than(roster.version()).is_some() {
            self.newer_roster_arrives().await;
            return Ok(true);
        }
        let mut retry_soon = false;
        let mut completed = Vec::new();
        for (slot, r, (dest, deps), stored) in rows {
            let missing = self.missing_homes(&r, &roster, &live, &dest);
            let complete = if r.deleted.is_some() {
                missing.is_empty()
            } else {
                self.check_placement(&dest, &r).is_ok()
            };
            if !complete {
                completed.push((slot, r, dest, deps, missing, Some(Lane::Parked)));
                continue;
            }
            if stored && missing.is_empty() && !dest.contains(&self.id()) {
                let node = self.clone();
                if let Err(e) = self
                    .parity_write(move |t| {
                        let roster = node.0.links.store.roster();
                        // Heard of meanwhile: checked again where the copy goes.
                        if node.0.links.store.newer_than(roster.version()).is_some() {
                            return Err(retry_write("a member named newer members"));
                        }
                        let (current, _) =
                            node.holders_and_dependencies(&r, &node.live_in(&roster), &roster);
                        if current.len() == dest.len()
                            && current.iter().all(|p| dest.contains(p))
                            && node.ideal_on(&r, &roster).iter().all(|p| dest.contains(p))
                        {
                            t.discard_after_copy(slot, lane, &r)?;
                        } else {
                            return Err(retry_write("placement changed before discard"));
                        }
                        Ok(())
                    })
                    .await
                {
                    tracing::debug!(%e, "parity discard pending");
                    retry_soon = true;
                }
            } else {
                completed.push((slot, r, dest, deps, missing, None));
            }
        }
        let mut completed = completed.into_iter();
        while completed.len() > 0 {
            let completed: Vec<_> = completed.by_ref().take(PARITY_COMMIT_ROWS).collect();
            let node = self.clone();
            let roster = roster.clone();
            let live = live.clone();
            if let Err(e) = self
                .parity_write(move |t| {
                    // Revalidate placement under the writer lock without ranking every row again.
                    if !Arc::ptr_eq(&roster, &node.0.links.store.roster()) {
                        return Err(retry_write("membership changed during parity"));
                    }
                    if node.0.links.store.newer_than(roster.version()).is_some() {
                        return Err(retry_write("a member named newer members"));
                    }
                    let current = node.live_in(&roster);
                    let mut skipped = false;
                    t.complete_parity(
                        lane,
                        completed
                            .into_iter()
                            .filter_map(|(slot, r, dest, deps, missing, next)| {
                                if current != live
                                    && node.holders_and_dependencies(&r, &current, &roster)
                                        != (dest, deps.clone())
                                {
                                    skipped = true;
                                    return None;
                                }
                                Some(crate::stray::ParityCompletion {
                                    slot,
                                    deleted: r.deleted,
                                    known: r.known_holders,
                                    dependencies: deps,
                                    missing,
                                    next,
                                })
                            }),
                    )?;
                    if skipped {
                        return Err(retry_write("holder changed during parity"));
                    }
                    Ok(())
                })
                .await
            {
                tracing::debug!(%e, "parity completion pending");
                retry_soon = true;
            }
        }
        Ok(retry_soon)
    }
    pub(super) async fn apply_parity(&self, reader: Target, lane: Lane) {
        let work = if lane == Lane::Fresh {
            &*self.0.fresh_work
        } else {
            &self.0.parity_work
        };
        let mut planner = Planner::open(reader).expect("open parity scratch index");
        let mut jobs = tokio::task::JoinSet::new();
        let mut retry = Vec::new();
        let mut more = true;
        loop {
            let mut replies = Vec::new();
            let mut wake = false;
            tokio::select! {
                Some(r)=jobs.join_next(),if !jobs.is_empty()=>replies.push(r.expect("peer copy task")),
                _=work.notified()=>wake=true,
                _=std::future::ready(()),if more || !retry.is_empty()=>{}
            }
            if wake && !more && !jobs.is_empty() && replies.is_empty() {
                // While a page is in flight amortize nearby commit notifications.
                // A free window or an idle lane does not wait for a timer.
                tokio::select! { Some(r)=jobs.join_next()=>replies.push(r.expect("peer copy task")), _=sleep(Duration::from_millis(8))=>{} }
            }
            while let Some(r) = jobs.try_join_next() {
                replies.push(r.expect("peer copy task"));
            }
            let node = self.clone();
            let (p, step) = tokio::task::spawn_blocking(move || {
                let step = planner.step(&node, lane, replies, retry, wake);
                (planner, step)
            })
            .await
            .expect("scan parity queue");
            planner = p;
            let step = match step {
                Ok(step) => step,
                Err(e) => {
                    // The scratch state may have advanced only partially. No
                    // durable row was completed by this step: rebuild from disk.
                    tracing::warn!(%e,"rebuilding parity scratch index");
                    jobs.shutdown().await;
                    sleep(Duration::from_millis(250)).await;
                    planner = Planner::open(planner.reader).expect("reopen parity scratch index");
                    retry = Vec::new();
                    more = true;
                    continue;
                }
            };
            more = step.more;
            retry = step.retry;
            for Page {
                peer,
                slots,
                records,
            } in step.pages
            {
                let node = self.clone();
                jobs.spawn(async move {
                    let refs = records.iter().map(|(_, r)| r).collect::<Vec<_>>();
                    let mut replies = slots
                        .into_iter()
                        .map(|slot| (slot, Err(retry_write("queued version changed"))))
                        .collect::<BTreeMap<_, _>>();
                    // Placed by a member list that a member has named as old: the copies would only be sent
                    // again. Wait for the newer list first, and send nothing while it does not come.
                    if node.newer_roster_arrives().await {
                        for (i, res) in node.copy_to_peer(peer, &refs).await {
                            replies.insert(records[i].0, res);
                        }
                    }
                    if replies.values().any(Result::is_err) {
                        sleep(Duration::from_millis(250)).await;
                    }
                    Feedback::Copied(Replies {
                        peer,
                        rows: replies.into_iter().collect(),
                    })
                });
            }
            if !step.complete.is_empty() {
                let slots = step.complete.iter().map(|r| r.0).collect::<Vec<_>>();
                let node = self.clone();
                jobs.spawn(async move {
                    let retry = node
                        .finish_parity_page(lane, step.complete, step.roster, step.live)
                        .await
                        .unwrap_or(true);
                    Feedback::Finished { slots, retry }
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Drive the real planner one feedback at a time. Contacts, receipts,
    // source commits and the return can thus be ordered without sleep races.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn missing_home_survives_return_on_either_side_of_completion() {
        let (_dir, source, peers) = wan_cluster_configured(
            &["far", "home"],
            "[tables.mail]\ntype='stray'\nparity.nodes=2",
        )
        .await;
        let roster = source.0.links.store.roster();
        let home = peers[1].id();
        // Pause automatic dispatch while we supply the same peer replies by hand.
        let workers: Vec<_> = source.0.tasks.lock().unwrap().drain(2..5).collect();
        for job in workers {
            job.abort();
            let _ = job.await;
        }
        let db = source.connection().unwrap();
        let reader = source
            .with_target({
                let p = source.0.cfg.node.data_dir.join("stray.db");
                move |t| t.reader(&p)
            })
            .await
            .unwrap();
        let mut planner = Planner::open(reader).unwrap();
        for return_first in [false, true] {
            let key = format!("race-{return_first}");
            source
                .put_stray(
                    "mail",
                    crate::Row {
                        id: key.clone(),
                        value: "live".into(),
                        blob: None,
                    },
                    &["fra-1", "far", "home"],
                )
                .await
                .unwrap();
            let mut step = planner
                .step(&source, Lane::Fresh, vec![], vec![], true)
                .unwrap();
            assert!(step.pages.iter().any(|p| p.peer == home));
            source.0.links.seen.lock().unwrap().leave(home);
            let restore = || {
                let mut c = source.0.links.seen.lock().unwrap();
                c.peers.remove(&home);
                c.touch(home);
            };
            loop {
                if !step.complete.is_empty() {
                    break;
                }
                let mut feedback = Vec::new();
                for page in step.pages {
                    let refs = page.records.iter().map(|r| &r.1).collect::<Vec<_>>();
                    let rows = if page.peer == home {
                        page.slots
                            .iter()
                            .map(|s| (*s, Err(not_connected("evicted"))))
                            .collect()
                    } else {
                        source
                            .copy_to_peer(page.peer, &refs)
                            .await
                            .into_iter()
                            .map(|(i, a)| (page.records[i].0, a))
                            .collect()
                    };
                    feedback.push(Feedback::Copied(Replies {
                        peer: page.peer,
                        rows,
                    }));
                }
                step = planner
                    .step(&source, Lane::Fresh, feedback, step.retry, false)
                    .unwrap();
            }
            assert!(!step.live.contains(&home));
            let slot = step.complete[0].0;
            if return_first {
                restore();
            }
            let retry = source
                .finish_parity_page(Lane::Fresh, step.complete, roster.clone(), step.live)
                .await
                .unwrap();
            if !return_first {
                let queued = db
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM stray.spread WHERE slot=?)",
                        [slot],
                        |r| r.get::<_, bool>(0),
                    )
                    .unwrap();
                let owed=db.query_row("SELECT EXISTS(SELECT 1 FROM stray.__murm_home_due WHERE slot=? AND peer=?)",rusqlite::params![slot,home as i64],|r|r.get::<_,bool>(0)).unwrap();
                assert!(
                    queued || owed,
                    "completion forgot a current home that never acknowledged slot {slot}"
                );
                restore();
            } else {
                assert!(
                    retry
                        || db
                            .query_row(
                                "SELECT EXISTS(SELECT 1 FROM stray.spread WHERE slot=?)",
                                [slot],
                                |r| r.get::<_, bool>(0)
                            )
                            .unwrap()
                );
            }
        }
        let mut cfg = source.0.cfg.clone();
        cfg.node.listen = source.0.peer.addr;

        source.stop().await.unwrap();
        let recovered = Node::start(cfg).await.unwrap();
        timeout(Duration::from_secs(6), async {
            while peers[1]
                .connection()
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM stray.records WHERE deleted IS NULL",
                    [],
                    |r| r.get::<_, u32>(0),
                )
                .unwrap()
                != 2
            {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        recovered.stop().await.unwrap();
        for p in peers {
            p.stop().await.unwrap();
        }
    }

    // Rows of `append.db` lie behind any new one of `stray.db`: with one place for both the scan would pass over that
    // one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_scan_finds_what_came_to_stray_db_behind_the_rows_of_append_db() {
        use super::super::append_mesh::{mesh, message};
        let (_dir, nodes) = mesh(&[
            ("l", crate::AppendStore::On),
            ("a", crate::AppendStore::Off),
        ])
        .await;
        let source = &nodes[0];
        let workers: Vec<_> = source.0.tasks.lock().unwrap().drain(2..5).collect();
        for job in workers {
            job.abort();
            let _ = job.await;
        }
        let reader = source
            .with_target({
                let p = source.0.cfg.node.data_dir.join("stray.db");
                move |t| t.reader(&p)
            })
            .await
            .unwrap();
        let mut planner = Planner::open(reader).unwrap();
        let mut seen = BTreeSet::new();
        // `x` is none of `append.db`.
        for id in ["1", "2", "x1", "3", "x2", "x3"] {
            let row = message(id);
            source.put_stray("message", row, &["l", "a"]).await.unwrap();
            planner
                .step(source, Lane::Fresh, vec![], vec![], true)
                .unwrap();
            while planner.scan.is_some() {
                planner
                    .step(source, Lane::Fresh, vec![], vec![], false)
                    .unwrap();
            }
            let slots: BTreeSet<i64> = planner
                .db
                .prepare("SELECT slot FROM item")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            let new: Vec<_> = slots.difference(&seen).copied().collect();
            assert_eq!(new.len(), 1, "{id} was passed over");
            assert_eq!(new[0] > APPEND_SLOTS, !id.starts_with('x'), "{id}");
            seen = slots;
        }
        for n in &nodes {
            n.stop().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn newer_members_named_while_a_copy_completes_count_too() {
        // The acknowledgements were counted by the old member list; a member names a newer one after the first
        // check but before the copy is completed or let go: the copy must not be completed.
        let (_dir, source, peers) = wan_cluster_configured(
            &["far", "home"],
            "[tables.mail]\ntype='stray'\nparity.nodes=2",
        )
        .await;
        let roster = source.0.links.store.roster();
        // Maintenance and both parity lanes stop, in the order `launch` starts them.
        let workers: Vec<_> = {
            let mut tasks = source.0.tasks.lock().unwrap();
            assert_eq!(tasks.len(), 7, "launch starts other tasks now");
            tasks.drain(2..5).collect()
        };
        for job in workers {
            job.abort();
            let _ = job.await;
        }
        let db = source.connection().unwrap();
        let reader = source
            .with_target({
                let p = source.0.cfg.node.data_dir.join("stray.db");
                move |t| t.reader(&p)
            })
            .await
            .unwrap();
        let mut planner = Planner::open(reader).unwrap();
        // Placed by the member list: the rows written here are held here and at one other member.
        for i in 0..20 {
            source
                .put_stray(
                    "mail",
                    crate::Row {
                        id: format!("row-{i}"),
                        value: "live".into(),
                        blob: None,
                    },
                    &[],
                )
                .await
                .unwrap();
        }
        let mut step = planner
            .step(&source, Lane::Fresh, vec![], vec![], true)
            .unwrap();
        let mut complete = Vec::new();
        timeout(Duration::from_secs(10), async {
            while complete.is_empty() {
                let mut feedback = Vec::new();
                for page in std::mem::take(&mut step.pages) {
                    let refs = page.records.iter().map(|r| &r.1).collect::<Vec<_>>();
                    let rows = source
                        .copy_to_peer(page.peer, &refs)
                        .await
                        .into_iter()
                        .map(|(i, a)| (page.records[i].0, a))
                        .collect();
                    feedback.push(Feedback::Copied(Replies {
                        peer: page.peer,
                        rows,
                    }));
                }
                step = planner
                    .step(&source, Lane::Fresh, feedback, step.retry.clone(), false)
                    .unwrap();
                complete.append(&mut step.complete);
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the copies never complete");
        let live = step.live.clone();
        let slots: Vec<i64> = complete.iter().map(|c| c.0).collect();
        // Hold the stray writer, so that the completion waits behind its first check.
        let (held, hold) = std::sync::mpsc::channel::<()>();
        let (go, wait) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::spawn({
            let source = source.clone();
            async move {
                source
                    .parity_write(move |_| {
                        held.send(()).unwrap();
                        wait.recv().unwrap();
                        Ok(())
                    })
                    .await
            }
        });
        tokio::task::spawn_blocking(move || hold.recv().unwrap())
            .await
            .unwrap();
        let finish = tokio::spawn({
            let source = source.clone();
            let roster = roster.clone();
            async move {
                source
                    .finish_parity_page(Lane::Fresh, complete, roster, live)
                    .await
            }
        });
        sleep(Duration::from_millis(300)).await;
        let mut newer = tonic::codegen::http::HeaderMap::new();
        newer.insert("roster", (roster.version() + 1).into());
        source.0.links.store.note(peers[0].id(), &newer);
        let named = Instant::now();
        go.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        let retry = finish.await.unwrap().unwrap();
        // Refused under the writer, at once: had the completion seen the newer list before it queued its write,
        // it would have waited five seconds for that list, and this test would show nothing.
        assert!(
            named.elapsed() < Duration::from_secs(4),
            "the completion saw the newer list before it reached the writer"
        );
        for slot in slots {
            let queued = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM stray.spread WHERE slot=?)",
                    [slot],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap();
            assert!(
                retry && queued,
                "slot {slot} completed by the old member list after a newer one was named"
            );
        }
        source.stop().await.unwrap();
        for p in peers {
            p.stop().await.unwrap();
        }
    }

    fn count_seed(n: &Node, seed: u64) -> u32 {
        // Compared whole: LIKE and GLOB stop at the NUL between table and id.
        let from = format!("mail\0seed-{seed:06}-");
        let end = format!("{from}\u{10ffff}");
        let sql = "SELECT count(*) FROM stray.records WHERE id>=? AND id<?";
        let db = n.connection().unwrap();
        db.query_row(sql, [from, end], |r| r.get(0)).unwrap()
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn seeded_home_flaps_recover_acknowledged_versions() {
        home_flaps(Duration::ZERO).await;
    }
    // Deletes collected, as Oy has it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn seeded_home_flaps_recover_acknowledged_versions_while_deletes_are_collected() {
        home_flaps(as_oy::COLLECT).await;
    }
    async fn home_flaps(collect: Duration) {
        // Set the count and first seed to replay any failure without depending
        // on a random clock. Each seed has an independent key set and restart.
        let first: u64 = std::env::var("MURM_FLAP_FIRST").map_or(0, |v| v.parse().unwrap());
        let count: u64 = std::env::var("MURM_FLAP_COUNT").map_or(3, |v| v.parse().unwrap());
        let mut cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
        cfg.collect_deletes("mail", collect).unwrap();
        let (_dir, leader, mut nodes) = wan_cluster_of(&["writer", "a", "b"], cfg).await;
        for seed in first..first + count {
            eprintln!("home-flap seed {seed}");
            let mut state = seed + 1;
            let mut next = || {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                state >> 32
            };
            let home_index = 1 + (next() % 2) as usize;
            let home = nodes[home_index].id();
            let name = nodes[home_index].0.cfg.node.id.clone();
            let other = nodes[3 - home_index].0.cfg.node.id.clone();
            let restart_at = 1 + (next() % 7) as usize;
            let source_first = next() % 2 == 0;
            let mut expected = BTreeMap::new();
            // The destination actually refuses writes during the flap, including
            // offers from other holders that haven't observed our eviction.
            refuse(&nodes[home_index], Some(|_, _| true));
            for i in 0..8 {
                if next() % 3 != 0 {
                    nodes[0].0.links.seen.lock().unwrap().leave(home);
                } else {
                    let mut seen = nodes[0].0.links.seen.lock().unwrap();
                    seen.peers.remove(&home);
                    seen.touch(home);
                }
                let key = format!("seed-{seed:06}-{i}");
                let mut names = vec!["writer", name.as_str()];
                if next() % 2 == 0 {
                    names.push(other.as_str());
                }
                let deleted = next() % 3 == 0 || i == 0;
                nodes[0]
                    .put_stray(
                        "mail",
                        crate::Row {
                            id: key.clone(),
                            value: "body".into(),
                            blob: None,
                        },
                        &names,
                    )
                    .await
                    .unwrap();
                if deleted {
                    nodes[0].delete_stray("mail", &key).await.unwrap();
                }
                expected.insert(
                    format!("mail\0{key}"),
                    (
                        names.into_iter().map(str::to_owned).collect::<Vec<_>>(),
                        deleted,
                    ),
                );
                if i == restart_at {
                    let idx = if source_first { 0 } else { home_index };
                    let mut cfg = nodes[idx].0.cfg.clone();
                    cfg.node.listen = nodes[idx].0.peer.addr;
                    nodes[idx].stop().await.unwrap();
                    nodes[idx] = Node::start(cfg).await.unwrap();
                }
                tokio::task::yield_now().await;
            }
            // It did refuse them, also after its own restart.
            assert_eq!(
                count_seed(&nodes[home_index], seed),
                0,
                "seed {seed}: the home stored something meanwhile"
            );
            refuse(&nodes[home_index], None);
            {
                let mut seen = nodes[0].0.links.seen.lock().unwrap();
                seen.peers.remove(&home);
                seen.touch(home);
            }
            let prefix = format!("mail\0seed-{seed:06}-");
            let end = format!("{prefix}\u{10ffff}");
            let mut mismatch = None;
            let result=timeout(Duration::from_secs(8),async{
                loop {
                    mismatch=None;
                    for node in std::iter::once(&leader).chain(&nodes) {
                        let db=node.connection().unwrap();
                        let mut stmt=db.prepare("SELECT id, deleted IS NOT NULL FROM stray.records WHERE id>=? AND id<?").unwrap();
                        let got=stmt.query_map([&prefix,&end],|r|Ok((r.get::<_,String>(0)?,r.get::<_,bool>(1)?))).unwrap().collect::<rusqlite::Result<BTreeMap<_,_>>>().unwrap();
                        let want=expected.iter().filter(|(_, (homes,_))|homes.contains(&node.0.cfg.node.id)).map(|(k,(_,deleted))|(k.clone(),*deleted)).collect::<BTreeMap<_,_>>();
                        if got!=want{mismatch=Some((node.0.cfg.node.id.clone(),got,want));break;}
                    }
                    if mismatch.is_none(){break;}
                    sleep(Duration::from_millis(20)).await;
                }
            }).await;
            if result.is_err() {
                for node in std::iter::once(&leader).chain(&nodes) {
                    let db = node.connection().unwrap();
                    let details=db.prepare("SELECT r.id,r.deleted,s.lane,s.known_holders,(SELECT group_concat(peer) FROM stray.__murm_home_due WHERE slot=r.slot) FROM stray.records r LEFT JOIN stray.spread s ON s.slot=r.slot WHERE r.id>=? AND r.id<?").unwrap().query_map([&prefix,&end],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,Option<i64>>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
                    eprintln!(
                        "seed {seed} node {} live {:?} rows {details:?}",
                        node.0.cfg.node.id,
                        node.live_members()
                    );
                }
            }
            assert!(
                result.is_ok(),
                "seed {seed} (node, actual, acknowledged ideal): {mismatch:?}"
            );
        }
        for n in nodes {
            n.stop().await.unwrap();
        }
        leader.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn returned_home_receives_every_one_of_504_addressed_keys() {
        let (_dir, source, mut peers) = wan_cluster_configured(
            &["far", "other", "blocked"],
            "[tables.probe]\ntype='stray'\nparity.nodes=2",
        )
        .await;
        let home = peers.pop().unwrap();
        let mut cfg = home.0.cfg.clone();
        cfg.node.listen = home.0.peer.addr;
        home.stop().await.unwrap();
        timeout(Duration::from_secs(8), async {
            while source.live_members().contains(&home.id()) {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let expected: BTreeSet<_> = (0..16120)
            .step_by(32)
            .map(|i| format!("mixed-{i}"))
            .collect();
        for key in &expected {
            source
                .put_stray(
                    "probe",
                    crate::Row {
                        id: key.clone(),
                        value: "body".into(),
                        blob: None,
                    },
                    &["fra-1", "far", "other", "blocked"],
                )
                .await
                .unwrap();
        }
        let db = source.connection().unwrap();
        timeout(Duration::from_secs(8), async {
            loop {
                let due: u32 = db
                    .query_row(
                        "SELECT count(*) FROM stray.__murm_home_due WHERE peer=?",
                        [home.id() as i64],
                        |r| r.get(0),
                    )
                    .unwrap();
                if due == 504 {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("all 504 completed copies must still be owed to the offline home");
        let recovered = Node::start(cfg).await.unwrap();
        for node in peers.iter().chain([&recovered]) {
            let db = node.connection().unwrap();
            let mut stmt = db.prepare("SELECT id FROM stray.probe").unwrap();
            timeout(Duration::from_secs(8), async {
                loop {
                    let actual = stmt
                        .query_map([], |r| r.get::<_, String>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<BTreeSet<_>>>()
                        .unwrap();
                    if actual == expected {
                        break;
                    }
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .expect("wrong home key set");
        }
        recovered.stop().await.unwrap();
        for node in peers {
            node.stop().await.unwrap();
        }
        source.stop().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_home_copy_still_wakes_substitute_handoff() {
        let (_dir, source, peers) =
            wan_cluster_configured(&["a", "b"], "[tables.mail]\ntype='stray'\nparity.nodes=2")
                .await;
        let spare = &peers[1];
        let homes = ["fra-1", "a"];
        source
            .put_stray(
                "mail",
                crate::Row {
                    id: "handoff".into(),
                    value: "value".into(),
                    blob: None,
                },
                &homes,
            )
            .await
            .unwrap();
        let key = "mail\0handoff";
        let row = source
            .with_target(move |t| Ok(t.lookup(key)?.unwrap()))
            .await
            .unwrap();
        let db = spare.connection().unwrap();
        // Let startup and roster repair settle before submitting to the writer
        // exactly what the RPC handed it, with the request's receiver dropped.
        timeout(Duration::from_secs(5),async{
            while !db.query_row("SELECT EXISTS(SELECT 1 FROM stray.__murm_repair_view) AND NOT EXISTS(SELECT 1 FROM stray.__murm_sweep)",[],|r|r.get::<_,bool>(0)).unwrap(){sleep(Duration::from_millis(10)).await;}
        }).await.unwrap();
        let roster = spare.0.links.store.roster();
        let (dest, deps) = spare.holders_and_dependencies(&row, &spare.live_in(&roster), &roster);
        assert!(!dest.contains(&spare.id()));
        let (reply, rx) = tokio::sync::oneshot::channel();
        drop(rx);
        spare
            .0
            .parity_writes
            .send(ParityWrite::Merge(vec![Write {
                columns: spare.decode_columns(&row),
                record: row,
                parity: true,
                dependencies: Some((deps, vec![])),
                reply,
            }]))
            .await
            .unwrap();
        // A writer fence ensures that absence cannot pass before INSERT commits.
        spare.parity_write(|_| Ok(())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            while db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM stray.records WHERE id=?)",
                    [key],
                    |r| r.get::<_, bool>(0),
                )
                .unwrap()
            {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("cancelled request left its committed repair asleep");
        for n in peers {
            n.stop().await.unwrap();
        }
        source.stop().await.unwrap();
    }
}
