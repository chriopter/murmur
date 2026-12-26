//! The hourly full repair check: every stray row here is compared with its holders, one small page at a time and at
//! most a third of the time, so that a small machine keeps serving. It reads placements only (no payload) and writes
//! nothing for a row whose holders have it. A holder that lacks a row fetches it while it answers; a row that needs
//! more (a surplus copy, a holder that did not answer) goes to the durable repair queue.
use super::*;

/// The pause after a page is this many times as long as the page took, and never longer than this.
const PAUSE_FACTOR: u32 = 2;
const PAUSE_MAX: Duration = Duration::from_secs(10);
/// A page whose holders do not answer is tried this often, then left to the repair queue.
const TRIES: u32 = 3;

pub(super) struct Audit {
    began: Instant,
    after: Cursor,
    through: Cursor,
    checked: u64,
    queued: u64,
    failed: u32,
    resume: Instant,
    page: Option<tokio::task::JoinHandle<(Result<Page>, Duration)>>,
}
struct Page {
    last: Option<i64>,
    checked: u64,
    queued: u64,
}
type Offers = Vec<(i64, (String, Option<i64>))>;

impl Audit {
    pub async fn start(node: &Node) -> Result<Self> {
        node.index_standalone_rows().await?;
        let through = node.with_target(|t| t.last()).await?;
        Ok(Self {
            began: Instant::now(),
            after: Cursor::default(),
            through,
            checked: 0,
            queued: 0,
            failed: 0,
            resume: Instant::now(),
            page: None,
        })
    }
    /// Takes the page under way if it has ended, and starts the next one once its pause is over (`go`: the members
    /// are settled). Never waits for a page. True once every row was checked.
    pub async fn tick(&mut self, node: &Node, go: bool) -> bool {
        if self.page.as_ref().is_some_and(|p| p.is_finished()) {
            let (page, took) = self
                .page
                .take()
                .expect("a page")
                .await
                .unwrap_or_else(|e| (Err(err(e)), PAUSE_MAX));
            self.resume = Instant::now() + (took * PAUSE_FACTOR).min(PAUSE_MAX);
            match page {
                Ok(page) => {
                    self.failed = 0;
                    self.checked += page.checked;
                    self.queued += page.queued;
                    let Some(last) = page.last else {
                        tracing::info!(
                            checked = self.checked,
                            queued = self.queued,
                            took_ms = self.began.elapsed().as_millis() as u64,
                            "full repair sweep: every stray row checked with its holders"
                        );
                        return true;
                    };
                    self.after.pass(last);
                }
                Err(e) => {
                    tracing::debug!(%e, "a page of the full repair sweep is tried again");
                    self.failed += 1;
                }
            }
        }
        if go && self.page.is_none() && Instant::now() >= self.resume {
            let (node, after, through) = (node.clone(), self.after, self.through);
            let last_try = self.failed + 1 >= TRIES;
            self.page = Some(tokio::spawn(async move {
                let started = Instant::now();
                let page = node.audit_page(after, through, last_try).await;
                (page, started.elapsed())
            }));
        }
        false
    }
}
impl Drop for Audit {
    fn drop(&mut self) {
        if let Some(page) = &self.page {
            page.abort();
        }
    }
}

impl Node {
    async fn audit_page(&self, after: Cursor, through: Cursor, last_try: bool) -> Result<Page> {
        let node = self.clone();
        let (last, checked, mut queue, offers) = tokio::task::spawn_blocking(move || {
            let rows =
                node.0
                    .repair_reader
                    .lock()
                    .unwrap()
                    .placements(after, through, PARITY_PAGE)?;
            let roster = node.0.links.store.roster();
            let live = node.live_in(&roster);
            let (last, checked) = (rows.last().map(|r| r.slot), rows.len() as u64);
            let mut queue = Vec::new();
            // Files apart: a holder cannot fetch one while it answers, which fails its whole page.
            let mut offers = BTreeMap::<(u64, bool), Offers>::new();
            for row in rows {
                match row.lane {
                    Some(Lane::Parked) => {
                        queue.push(row.slot);
                        continue;
                    }
                    Some(_) => continue,
                    None => {}
                }
                let r = &row.record;
                let (dest, deps) = node.holders_and_dependencies(r, &live, &roster);
                let missing = node.missing_homes(r, &roster, &live, &dest);
                if !dest.contains(&node.id())
                    || deps.into_iter().collect::<BTreeSet<_>>() != row.dependencies
                    || !missing.iter().all(|p| row.due.contains(p))
                    || node.check_placement(&dest, r).is_err()
                {
                    queue.push(row.slot);
                    continue;
                }
                for peer in dest.into_iter().filter(|p| *p != node.id()) {
                    offers
                        .entry((peer, row.file))
                        .or_default()
                        .push((row.slot, (r.row.id.clone(), r.deleted)));
                }
            }
            Ok::<_, std::io::Error>((last, checked, queue, offers))
        })
        .await
        .map_err(err)??;
        let replies = join_all(offers.into_iter().map(|((peer, _), rows)| async move {
            let (slots, keys): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
            let reply: Result<Vec<Option<CopyAck>>> =
                async { self.0.links.get(peer)?.call("offer", &keys).await }.await;
            (slots, reply)
        }))
        .await;
        for (slots, reply) in replies {
            match reply {
                Ok(acks) if acks.len() == slots.len() => queue.extend(
                    slots
                        .into_iter()
                        .zip(acks)
                        .filter(|(_, ack)| ack.is_none())
                        .map(|(slot, _)| slot),
                ),
                _ if last_try => queue.extend(slots),
                Ok(_) => return Err(err("incomplete answer to a repair page")),
                Err(e) => return Err(e),
            }
        }
        queue.sort_unstable();
        queue.dedup();
        let queued = queue.len() as u64;
        for slots in queue.chunks(PARITY_COMMIT_ROWS) {
            let slots = slots.to_vec();
            self.parity_write(move |t| t.queue_slots(&slots)).await?;
            self.0.parity_work.notify_one();
        }
        Ok(Page {
            last,
            checked,
            queued,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: Duration = Duration::from_secs(5);
    async fn mesh() -> (tempfile::TempDir, Vec<Node>) {
        let mut cfg = test_config("[tables.mail]\ntype='stray'\nparity.nodes=2");
        cfg.full_repair_every = Some(EVERY);
        let (dir, leader, followers) = wan_cluster_of(&["b", "c"], cfg).await;
        (dir, std::iter::once(leader).chain(followers).collect())
    }
    fn count(node: &Node, sql: &str) -> u32 {
        let db = node.connection().unwrap();
        db.query_row(sql, [], |r| r.get(0)).unwrap()
    }
    async fn until(within: Duration, what: &str, mut f: impl FnMut() -> bool) {
        let reached = timeout(within, async {
            while !f() {
                sleep(Duration::from_millis(20)).await;
            }
        });
        assert!(reached.await.is_ok(), "{what}");
    }
    const LIVE: &str = "SELECT count(*) FROM stray.records WHERE deleted IS NULL";
    const GONE: &str = "SELECT count(*) FROM stray.records WHERE deleted IS NOT NULL";
    const QUEUE: &str = "SELECT count(*) FROM stray.spread";

    // Rows on the first two nodes: 600 live, a file and 20 deletes.
    async fn fill(nodes: &[Node]) {
        let names = [nodes[0].0.peer.name.as_str(), &nodes[1].0.peer.name];
        for i in 0..620 {
            let row = test_row(&format!("row-{i}"));
            nodes[0].put_stray("mail", row, &names).await.unwrap();
        }
        let file = &[7u8; 10_000][..];
        nodes[0]
            .put_stray_reader("mail", test_row("file"), file, &names)
            .await
            .unwrap();
        for i in 600..620 {
            let id = format!("row-{i}");
            nodes[0].delete_stray("mail", &id).await.unwrap();
        }
        until(Duration::from_secs(20), "the copies do not settle", || {
            nodes.iter().all(|n| count(n, QUEUE) == 0)
                && nodes[..2]
                    .iter()
                    .all(|n| (count(n, LIVE), count(n, GONE)) == (601, 20))
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_full_sweep_writes_nothing_for_rows_their_holders_have_and_refills_what_one_lost() {
        let (_dir, nodes) = mesh().await;
        fill(&nodes).await;
        // Those of `stray.db` itself, and those of `append.db`, which counts its own.
        let db = attached(&nodes[0].0.cfg.node.data_dir).unwrap();
        db.execute_batch(
            "CREATE TABLE stray.queued(slot INTEGER);
            CREATE TRIGGER stray.note_queued AFTER INSERT ON spread BEGIN INSERT INTO queued VALUES(NEW.slot); END;",
        )
        .unwrap();
        let appended = || {
            let target = nodes[0].0.target.lock().unwrap();
            target.append_store().map_or(0, |append| append.queued())
        };
        let before = appended();
        let queued = || {
            let sql = "SELECT count(*) FROM stray.queued";
            db.query_row(sql, [], |r| r.get::<_, u32>(0)).unwrap() as u64 + appended() - before
        };
        sleep(EVERY * 2 + Duration::from_secs(4)).await;
        assert_eq!(queued(), 0);
        // A holder loses rows, a delete and a file without knowing it.
        let lost: Vec<String> = (100..300)
            .chain(600..620)
            .map(|i| format!("mail\0row-{i}"))
            .chain(["mail\0file".into()])
            .collect();
        nodes[1].with_target(move |t| lose(t, &lost)).await.unwrap();
        assert_eq!((count(&nodes[1], LIVE), count(&nodes[1], GONE)), (400, 0));
        until(EVERY * 3, "a lost copy did not come back", || {
            (count(&nodes[1], LIVE), count(&nodes[1], GONE)) == (601, 20)
        })
        .await;
        // The holder fetches what it lacks while it is asked; only a file cannot be had so, and waits.
        let before = queued();
        assert!(before >= 1);
        // The count itself sees a row that is queued, in the store this node has it in.
        nodes[0]
            .with_target(|t| {
                let mut at = Cursor::default();
                loop {
                    let page = t.batch(at, 64, None)?;
                    if let Some((slot, _)) = page.iter().find(|(_, r)| r.row.id == "mail\0row-0") {
                        return t.queue_slots(&[*slot]);
                    }
                    at.pass(page.last().expect("row-0 is not here").0);
                }
            })
            .await
            .unwrap();
        assert!(queued() > before, "not counted");
        for node in nodes {
            node.stop().await.unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_surplus_copy_goes_only_once_the_holders_have_theirs() {
        let (_dir, nodes) = mesh().await;
        fill(&nodes).await;
        // The third node holds copies that are not its own, and does not know it: nothing is queued for them.
        let rows = nodes[0]
            .with_target(|t| {
                // A page is of one store.
                let (mut at, mut rows) = (Cursor::default(), Vec::new());
                while rows.len() < 64 {
                    let page = t.batch(at, 64 - rows.len(), None)?;
                    at.pass(page.last().expect("too few rows").0);
                    rows.extend(page.into_iter().map(|(_, r)| r));
                }
                Ok(rows)
            })
            .await
            .unwrap();
        let held = rows.len() as u32;
        // One of the holders lacks these rows, and cannot take them for now. By id: its slots may be other rows'.
        let ids: Vec<String> = rows.iter().map(|r| r.row.id.clone()).collect();
        refuse(&nodes[1], Some(|_, new| new));
        nodes[1].with_target(move |t| lose(t, &ids)).await.unwrap();
        assert_eq!(count(&nodes[1], LIVE), 601 - held);
        nodes[2].merge_batch(rows).await.unwrap();
        nodes[2]
            .parity_write(|t| t.clear_copy_work())
            .await
            .unwrap();
        sleep(EVERY * 2).await;
        assert_eq!(
            count(&nodes[2], LIVE),
            held,
            "a copy went while a holder lacks it"
        );
        refuse(&nodes[1], None);
        until(EVERY * 4, "the surplus copies stay", || {
            let rest = count(&nodes[2], "SELECT count(*) FROM stray.records");
            // Never fewer than two copies of a row: what is gone here is there.
            rest == 0 && count(&nodes[1], LIVE) == 601
        })
        .await;
        assert_eq!(count(&nodes[0], LIVE), 601);
        for node in nodes {
            node.stop().await.unwrap();
        }
    }
}
