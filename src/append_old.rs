//! Probe only: `stray.db` as this version makes, writes and copies it, beside which `append` is measured and tested.
use super::*;
pub(crate) use crate::stray::record;
use crate::stray::{Record, Row, Target, Write, owed};

const MESSAGE: &str = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, device TEXT, received_at INTEGER, envelope TEXT);
CREATE INDEX IF NOT EXISTS message_idx1 ON message(device,id);
CREATE INDEX IF NOT EXISTS message_idx2 ON message(received_at);";

/// `stray.db` as Murmur makes and writes it.
pub struct Old(pub(crate) Target, Connection);
impl Old {
    pub fn open(dir: &Path) -> Self {
        let table = crate::Table::Stray {
            schema: Some(MESSAGE.into()),
            parity: None,
        };
        let tables = [("message".to_owned(), table)].into();
        let t =
            Target::open_collecting(dir.into(), &tables, &Default::default(), Default::default())
                .unwrap();
        let db = Connection::open(dir.join("stray.db")).unwrap();
        Self(t, db)
    }
    pub(crate) fn write(&self, records: Vec<Record>) -> Result<()> {
        self.write_owing(records.into_iter().map(|r| (r, Debt::default())).collect())
    }
    pub(crate) fn write_owing(&self, records: Vec<(Record, Debt)>) -> Result<()> {
        let mut replies = Vec::new();
        let batch = records.into_iter().map(|(record, debt)| {
            let (reply, done) = tokio::sync::oneshot::channel();
            replies.push(done);
            Write {
                record,
                columns: None,
                parity: debt.parity,
                dependencies: debt.dependencies,
                reply,
            }
        });
        self.0.write_batch(batch.collect());
        replies
            .into_iter()
            .try_for_each(|mut r| r.try_recv().unwrap()?.require_stored())
    }
}
impl Stray for Old {
    fn there(&self, id: u64) -> Result<There> {
        let mut s = self
            .1
            .prepare_cached("SELECT deleted FROM records WHERE id='message'||char(0)||?")
            .map_err(err)?;
        let row = s
            .query_row([id.to_string()], |r| r.get::<_, Option<i64>>(0))
            .optional()
            .map_err(err)?;
        Ok(row.map_or(There::Nothing, |d| {
            if d.is_some() {
                There::Deleted
            } else {
                There::Row
            }
        }))
    }
    fn put(&self, rows: &[(Waiting, Stand)]) -> Result<()> {
        self.0.synced(true)?;
        self.write_owing(rows.iter().map(|(y, s)| (record(y), owed(s))).collect())?;
        self.0.synced(false)
    }
    fn delete(&self, ends: &[(Tomb, Stand)]) -> Result<()> {
        self.0.synced(true)?;
        let end = |(t, s): &(Tomb, Stand)| (self.tomb(t), owed(s));
        self.write_owing(ends.iter().map(end).collect())?;
        self.0.synced(false)
    }
    fn ask_holders(&self, ids: &[u64]) -> Result<()> {
        self.0.ask_holders(ids)
    }
}
fn tomb(addr: String, aliases: Vec<String>, id: String) -> Record {
    Record {
        path: None,
        known_holders: None,
        digest: None,
        has_nodes: false,
        addr,
        aliases,
        written: 0,
        row: Row {
            id,
            value: String::new(),
            blob: None,
        },
        deleted: Some(crate::stray::now()),
    }
}

/// One page of a sweep that finds each row to be checked (`queue_repair`).
pub fn repair_step(store: &Store, after: i64) -> Option<i64> {
    let check = |_: i64, _: &str, _: Option<&[String]>, _: &str| (Some(Vec::new()), None);
    let page = store.queue_repair(None, after, i64::MAX, 256, &check, false);
    page.unwrap()
}
/// One page of rows whose holders have them, but for one out of reach (`complete_parity`).
pub fn finish_step(store: &Store, after: i64) -> Option<i64> {
    let page = store.placements(after, i64::MAX, 96);
    let last = page.last()?.slot;
    let done = page.into_iter().map(|p| crate::stray::ParityCompletion {
        slot: p.slot,
        deleted: p.record.deleted,
        known: store.stand(p.slot).unwrap().known,
        dependencies: p.dependencies.into_iter().collect(),
        missing: vec![77],
        next: None,
    });
    store
        .complete_parity(crate::stray::Lane::Repair, done)
        .unwrap();
    Some(last)
}

type Ask = (Op, mpsc::Sender<Result<Done>>);
/// Today's way in: one writer behind the lock lookups take too, its commits not synced, and the checkpoint thread.
pub struct Today {
    ops: Option<mpsc::SyncSender<Ask>>,
    pub old: Arc<Mutex<Old>>,
    writer: Option<std::thread::JoinHandle<()>>,
    _checkpoint: crate::checkpoint::Checkpoint,
}
impl Today {
    pub fn start(dir: &Path) -> Self {
        let old = Arc::new(Mutex::new(Old::open(dir)));
        let (ops, asked) = mpsc::sync_channel::<Ask>(1024);
        let target = old.clone();
        let writer = std::thread::spawn(move || {
            while let Ok(first) = asked.recv() {
                let mut batch = vec![first];
                batch.extend(asked.try_iter().take(255));
                let target = target.lock().unwrap();
                let rows = batch.iter().map(|(op, _)| match op {
                    Op::Put(row) => record(row),
                    Op::Delete(id, at) => target.tomb(&(*id, *at).into()),
                    Op::Bury(tomb) => target.tomb(tomb),
                });
                let done = target.write(rows.collect());
                for (_, reply) in batch {
                    let _ = reply.send(done.as_ref().map(|()| Done::Stored).map_err(err));
                }
            }
        });
        let _checkpoint = crate::checkpoint::Checkpoint::start(&dir.join("stray.db")).unwrap();
        Self {
            ops: Some(ops),
            old,
            writer: Some(writer),
            _checkpoint,
        }
    }
    pub fn ask(&self, op: Op) -> mpsc::Receiver<Result<Done>> {
        let (reply, done) = mpsc::channel();
        let _ = self.ops.as_ref().unwrap().send((op, reply));
        done
    }
}
impl Drop for Today {
    fn drop(&mut self) {
        self.ops = None;
        let _ = self.writer.take().unwrap().join();
    }
}
impl Old {
    pub(crate) fn tomb(&self, t: &Tomb) -> Record {
        // As `Node::delete_stray_many` does, with the row's own addresses where there is one.
        let id = format!("message\0{}", t.id);
        let mut r = match (self.0.lookup(&id).unwrap(), &t.place) {
            (Some(r), _) => r,
            (None, Some(p)) if !p.addr.is_empty() => Record {
                has_nodes: true,
                written: t.written,
                ..tomb(p.addr.clone(), p.aliases.clone(), id)
            },
            _ => tomb(id.clone(), vec![], id),
        };
        r.row.value.clear();
        r.deleted = Some(t.at);
        r
    }
    /// The full repair's page: how many rows, and the last slot.
    pub fn placements(&self, after: i64, limit: usize) -> (usize, i64) {
        let rows = self.0.placements(after, i64::MAX, limit).unwrap();
        (rows.len(), rows.last().map_or(after, |r| r.slot))
    }
    /// A page of rows with their contents, as a repair sends them.
    pub fn page(&self, after: i64, limit: usize) -> (usize, i64) {
        let (rows, _) = self.0.batch_page(after, limit, None).unwrap();
        (rows.len(), rows.last().map_or(after, |r| r.0))
    }
}
