use crate::limit::Limit;
use crate::relation::{Relation, literal};
use crate::{Result, Row, Value, err, value::Bound};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// A receiver that takes nothing for `STALLED` has given up an answer that keeps its snapshot, and none keeps it for
/// longer than `LONGEST`: the WAL holds what a snapshot needs. (A read under way is finished.) The last part, which
/// needs no snapshot any more, may wait for `LONGEST` a batch.
const STALLED: Duration = Duration::from_secs(30);
const LONGEST: Duration = Duration::from_secs(300);

/// Reuse idle connections without letting a slow query stream hold up other readers.
pub(crate) struct Readers {
    path: PathBuf,
    keep: usize,
    // Work on the database, and answers that keep their snapshot while the receiver takes a part.
    pub answering: Limit,
    pub long: Limit,
    stalled: Duration,
    longest: Duration,
    idle: Mutex<Vec<Connection>>,
    points: thread_local::ThreadLocal<Connection>,
}

impl Readers {
    /// `queries`: how many are answered at once, how many long answers are on their way at once, and how many idle
    /// connections stay open.
    pub fn new(path: PathBuf, queries: usize) -> Self {
        Self {
            path,
            keep: queries,
            answering: Limit::new(queries),
            long: Limit::new(queries),
            stalled: STALLED,
            longest: LONGEST,
            idle: Mutex::default(),
            points: Default::default(),
        }
    }

    fn open(&self) -> Result<Connection> {
        use rusqlite::OpenFlags;
        Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(err)
    }

    pub fn point(&self) -> Result<&Connection> {
        self.points.get_or_try(|| self.open())
    }

    pub fn snapshot<T>(&self, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let mut db = self.take()?;
        let result = {
            let tx = db.transaction().map_err(err)?;
            read(&tx)
        };
        self.give_back(db);
        result
    }

    fn take(&self) -> Result<Connection> {
        let cached = self.idle.lock().unwrap().pop();
        cached.map_or_else(|| self.open(), Ok)
    }

    fn give_back(&self, db: Connection) {
        let mut idle = self.idle.lock().unwrap();
        if idle.len() < self.keep {
            idle.push(db);
        }
    }

    /// Answer `query` from one snapshot, batch by batch. Each part is read in a slot of `answering`; while the
    /// receiver takes it, no slot, thread or lock is held, only the snapshot, and only by as many answers as `long`
    /// has places. Dropped at any point, it closes its connection, and the snapshot with it.
    pub async fn answer<T, F>(
        self: &Arc<Self>,
        query: Query,
        encode: fn(Vec<Row>) -> Result<T>,
        mut send: impl FnMut(T) -> F,
    ) -> Result<()>
    where
        T: Send + 'static,
        F: Future<Output = Result<()>>,
    {
        let late = || err("the answer to a query was not taken in time");
        let query = Arc::new(query);
        let mut place = None;
        let mut open: Option<Snapshot> = None;
        loop {
            let until = open.as_ref().map(|o| o.since + self.longest);
            let (readers, asked) = (self.clone(), query.clone());
            let read = self.answering.run(move || {
                let mut open = match open {
                    Some(open) => open,
                    None => {
                        let db = readers.take()?;
                        db.execute_batch("BEGIN").map_err(err)?;
                        Snapshot {
                            db,
                            since: Instant::now(),
                            rest: None,
                        }
                    }
                };
                let batches = asked.part(&open.db, &mut open.rest)?;
                let batches = batches
                    .into_iter()
                    .map(encode)
                    .collect::<Result<Vec<_>>>()?;
                if open.rest.is_some() {
                    return Ok((batches, Some(open)));
                }
                open.db.execute_batch("COMMIT").map_err(err)?;
                readers.give_back(open.db);
                Ok((batches, None))
            });
            let batches;
            (batches, open) = match until {
                // Waiting for a slot counts too: a read that has not begun is dropped with its snapshot.
                Some(until) if Instant::now() < until => tokio::time::timeout_at(until, read)
                    .await
                    .map_err(|_| late())??,
                Some(_) => return Err(late()),
                None => read.await?,
            };
            if open.is_none() {
                // Without a snapshot the place is another answer's, however long this receiver takes.
                place = None;
            } else if place.is_none() {
                place = self.long.try_slot();
                if place.is_none() {
                    // Nothing is sent yet: wait without the snapshot, and read again from a new one.
                    drop(batches);
                    open = None;
                    place = Some(self.long.slot().await);
                    continue;
                }
            }
            for batch in batches {
                let now = Instant::now();
                let until = match &open {
                    Some(open) => (now + self.stalled).min(open.since + self.longest),
                    None => now + self.longest,
                };
                // `timeout_at` alone lets a send that is ready at once pass, however late it is.
                if now >= until {
                    return Err(late());
                }
                tokio::time::timeout_at(until, send(batch))
                    .await
                    .map_err(|_| late())??;
            }
            if open.is_none() {
                return Ok(());
            }
        }
    }
}

/// What a long answer keeps between its parts.
struct Snapshot {
    // In its transaction.
    db: Connection,
    since: Instant,
    rest: Option<Rest>,
}

/// The rows of an answer after its first part.
struct Rest {
    // The next rows' ids, in the query's order.
    ids: std::collections::VecDeque<Value>,
    // How many rows are listed in `ids` or were sent.
    listed: i64,
    // `ids` ends with the query's last row.
    all: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Query {
    pub table: String,
    pub predicate: String,
    pub params: Vec<Bound>,
    pub order: String,
    pub take: i64,
}
pub(crate) const PAGE_LIMIT: i64 = 4096;

impl Query {
    pub fn visit(&self, db: &Connection, mut emit: impl FnMut(Row) -> Result<()>) -> Result<()> {
        self.scan(db, |row| emit(row).map(|()| true)).map(|_| ())
    }
    /// The rows in order, until `emit` does not take one (false). Then: how many it took.
    fn scan(
        &self,
        db: &Connection,
        mut emit: impl FnMut(Row) -> Result<bool>,
    ) -> Result<Option<i64>> {
        db.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
            .map_err(err)?;
        let Self {
            table,
            predicate,
            params,
            order,
            take,
        } = self;
        if *take < 0 {
            return Err(err("invalid stray page size"));
        }
        let relation = Relation::load(db, table)?;
        let prefix = format!("{}||char(0)||", literal(table));
        let sql = format!(
            "SELECT {prefix}id,{} FROM {} WHERE ({predicate}) ORDER BY {order}, id LIMIT ? OFFSET ?",
            relation.payload(),
            relation.table
        );
        let mut stmt = db.prepare_cached(&sql).map_err(err)?;
        let mut offset = 0;
        loop {
            let page = (take - offset).min(PAGE_LIMIT);
            let bounds = [Value::Integer(page), Value::Integer(offset)];
            let bindings = params.iter().map(|p| &p.0).chain(&bounds);
            let mut count = 0;
            for row in stmt
                .query_map(params_from_iter(bindings), |r| {
                    Ok(Row {
                        id: r.get(0)?,
                        value: r.get(1)?,
                        blob: None,
                    })
                })
                .map_err(err)?
            {
                if !emit(row.map_err(err)?)? {
                    return Ok(Some(offset + count));
                }
                count += 1;
            }
            offset += count;
            if count < page || offset == *take {
                break;
            }
        }
        Ok(None)
    }
    /// The next batches of the answer, and in `rest` what comes after them. The first part runs the query as it is; if
    /// there is more, the ids of the remaining rows are listed once, and later parts read them by id. Running the query
    /// again for every part would read, and often sort, all rows each time.
    fn part(&self, db: &Connection, rest: &mut Option<Rest>) -> Result<Vec<Vec<Row>>> {
        let mut batches = Batches::default();
        let Some(later) = rest else {
            let sent = self.scan(db, |row| Ok(batches.add(row).is_none()))?;
            *rest = sent.map(|listed| Rest {
                ids: Default::default(),
                listed,
                all: false,
            });
            return Ok(batches.finish());
        };
        let relation = Relation::load(db, &self.table)?;
        let mut by_id = db
            .prepare_cached(&format!(
                "SELECT {}||char(0)||id,{} FROM {} WHERE id=?",
                literal(&self.table),
                relation.payload(),
                relation.table
            ))
            .map_err(err)?;
        loop {
            let Some(id) = later.ids.pop_front() else {
                if later.all {
                    break;
                }
                self.list(db, &relation, later)?;
                continue;
            };
            let row = by_id
                .query_row([&id], |r| {
                    Ok(Row {
                        id: r.get(0)?,
                        value: r.get(1)?,
                        blob: None,
                    })
                })
                .map_err(err)?;
            if batches.add(row).is_some() {
                later.ids.push_front(id);
                return Ok(batches.finish());
            }
        }
        *rest = None;
        Ok(batches.finish())
    }
    /// The ids of the rows after those `rest` had, in the query's order.
    fn list(&self, db: &Connection, relation: &Relation, rest: &mut Rest) -> Result<()> {
        // What one answer keeps in memory of a very long rest.
        const IDS: i64 = 64 * 1024;
        let count = (self.take - rest.listed).min(IDS);
        let sql = format!(
            "SELECT id FROM {} WHERE ({}) ORDER BY {}, id LIMIT ? OFFSET ?",
            relation.table, self.predicate, self.order
        );
        let bounds = [Value::Integer(count), Value::Integer(rest.listed)];
        let bindings = self.params.iter().map(|p| &p.0).chain(&bounds);
        rest.ids = db
            .prepare_cached(&sql)
            .map_err(err)?
            .query_map(params_from_iter(bindings), |r| r.get(0))
            .map_err(err)?
            .collect::<rusqlite::Result<_>>()
            .map_err(err)?;
        let found = rest.ids.len() as i64;
        rest.listed += found;
        rest.all = found < count || rest.listed == self.take;
        Ok(())
    }
}

/// Rows in batches of about 900 KB, as many as one part has.
#[derive(Default)]
struct Batches {
    done: Vec<Vec<Row>>,
    batch: Vec<Row>,
    size: usize,
}
impl Batches {
    /// The row back if this part is full.
    fn add(&mut self, row: Row) -> Option<Row> {
        const BATCH: usize = 900 * 1024;
        const BATCHES: usize = 4;
        let bytes = row.id.len() + row.value.len() + 32;
        if !self.batch.is_empty() && self.size + bytes >= BATCH {
            self.done.push(std::mem::take(&mut self.batch));
            self.size = 0;
        }
        if self.done.len() == BATCHES {
            return Some(row);
        }
        self.size += bytes;
        self.batch.push(row);
        None
    }
    fn finish(mut self) -> Vec<Vec<Row>> {
        if !self.batch.is_empty() {
            self.done.push(self.batch);
        }
        self.done
    }
}

/// Where a query over several members puts their rows together.
pub(crate) struct Workspace {
    db: Connection,
    relation: Relation,
}
impl Workspace {
    /// `create` is the table's entry of `Target::workspaces`.
    pub fn open(table: &str, create: &str) -> Result<Self> {
        let db = Connection::open_in_memory().map_err(err)?;
        db.execute_batch("CREATE TABLE records(id TEXT PRIMARY KEY); BEGIN")
            .map_err(err)?;
        db.execute_batch(create).map_err(err)?;
        let relation = Relation::load(&db, table)?;
        Ok(Self { db, relation })
    }
    /// Take in members' rows, each once.
    pub fn add(&self, rows: impl IntoIterator<Item = Row>) -> Result<()> {
        for hit in rows {
            let fresh = self
                .db
                .execute("INSERT OR IGNORE INTO records VALUES(?)", [&hit.id])
                .map_err(err)?
                != 0;
            let id = hit
                .id
                .split_once('\0')
                .ok_or_else(|| err("invalid qualified id"))?
                .1;
            if fresh {
                self.relation.insert(&self.db, id, &hit.value, false)?;
            }
        }
        Ok(())
    }
    pub fn ids(&self) -> Result<Vec<String>> {
        self.db
            .prepare("SELECT id FROM records")
            .map_err(err)?
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(err)
    }
    /// The query's rows, without those a member says are deleted.
    pub fn answer(
        &self,
        deleted: Vec<String>,
        query: &Query,
        emit: impl FnMut(Row) -> Result<()>,
    ) -> Result<()> {
        for key in deleted {
            if let Some((_, id)) = key.split_once('\0') {
                self.relation.remove(&self.db, id, false)?;
            }
        }
        query.visit(&self.db, emit)
    }
}

pub(crate) fn deleted_ids(db: &Connection, ids: &[String]) -> Result<Vec<String>> {
    if ids.len() > PAGE_LIMIT as usize {
        return Err(err("too many candidate IDs"));
    }
    let mut stmt = db
        .prepare_cached("SELECT 1 FROM records WHERE id=? AND deleted IS NOT NULL")
        .map_err(err)?;
    let mut deleted = Vec::new();
    for id in ids {
        if stmt.exists([id]).map_err(err)? {
            deleted.push(id.clone());
        }
    }
    Ok(deleted)
}

fn id_parameter(term: &str) -> Option<&str> {
    let (col, test) = term.trim().split_once('=')?;
    let rhs = test.strip_prefix('=').unwrap_or(test).trim();
    let index = rhs.strip_prefix('?')?;
    (col.trim().eq_ignore_ascii_case("id") && index.bytes().all(|b| b.is_ascii_digit()))
        .then_some(index)
}
pub(crate) fn exact_id(predicate: &str) -> bool {
    matches!(id_parameter(predicate), Some("" | "1"))
}
#[test]
fn live_query_needs_only_the_application_table() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE mail(id TEXT PRIMARY KEY,recipient TEXT COLLATE NOCASE);
        INSERT INTO mail VALUES('a','Alice'),('b','Bob')",
    )
    .unwrap();
    let query = Query {
        table: "mail".into(),
        predicate: "recipient = ?".into(),
        params: vec![Bound(Value::Text("alice".into()))],
        order: "id".into(),
        take: 1,
    };
    let mut ids = Vec::new();
    query
        .visit(&db, |row| {
            ids.push(row.id);
            Ok(())
        })
        .unwrap();
    assert_eq!(ids, ["mail\0a"]);
}

#[test]
fn requested_rows_can_span_multiple_bounded_pages() {
    let db = Connection::open_in_memory().unwrap();
    Relation::init(&db, "mail", None).unwrap();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4100)
        INSERT INTO mail SELECT printf('%05d',i),'message' FROM n;",
    )
    .unwrap();
    let query = Query {
        table: "mail".into(),
        predicate: "1".into(),
        params: vec![],
        order: "id".into(),
        take: 4100,
    };
    let mut ids = Vec::new();
    query
        .visit(&db, |hit| {
            ids.push(hit.id);
            Ok(())
        })
        .unwrap();
    assert_eq!(ids.len(), 4100);
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
}

#[cfg(test)]
mod answer_tests {
    use super::*;

    // A store of `rows` rows of 500 KB, and a query for all of them.
    fn store(queries: usize, rows: usize) -> (tempfile::TempDir, Connection, Readers, Query) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stray.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0")
            .unwrap();
        Relation::init(&db, "mail", None).unwrap();
        for i in 0..rows {
            let id = format!("{i:03}");
            db.execute("INSERT INTO mail VALUES(?,?)", [id, "x".repeat(500_000)])
                .unwrap();
        }
        let query = Query {
            table: "mail".into(),
            predicate: "1".into(),
            params: vec![],
            order: "id".into(),
            take: 1000,
        };
        (dir, db, Readers::new(path, queries), query)
    }
    // Whether some reader still needs what the WAL holds.
    fn pinned(db: &Connection) -> bool {
        db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
            != 0
    }
    async fn unpinned(db: &Connection) {
        for _ in 0..500 {
            if !pinned(db) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("a snapshot stays open");
    }

    #[tokio::test]
    async fn every_part_is_from_the_first_ones_state() {
        let (_dir, db, readers, query) = store(1, 30);
        let readers = Arc::new(readers);
        let db = Arc::new(Mutex::new(db));
        let got = Arc::new(Mutex::new(Vec::new()));
        let mut batches = 0;
        let changed = db.clone();
        readers
            .answer(query, Ok, |rows| {
                batches += 1;
                // Behind the offset, ahead of it and at the end: an offset in a newer state would skip or repeat.
                changed
                    .lock()
                    .unwrap()
                    .execute_batch(&format!(
                        "DELETE FROM mail WHERE id IN('{:03}','{:03}');
                        INSERT INTO mail VALUES('000-{batches}','new'),('zzz-{batches}','new')",
                        batches,
                        29 - batches,
                    ))
                    .unwrap();
                got.lock().unwrap().extend(rows.into_iter().map(|r| r.id));
                async { Ok(()) }
            })
            .await
            .unwrap();
        drop(changed);
        let expected: Vec<_> = (0..30).map(|i| format!("mail\0{i:03}")).collect();
        assert_eq!(*got.lock().unwrap(), expected);
        assert!(batches > 8, "{batches} batches: not several parts");
        let db = Arc::into_inner(db).unwrap().into_inner().unwrap();
        unpinned(&db).await;
    }

    #[tokio::test]
    async fn an_answer_given_up_midway_leaves_nothing_behind() {
        let (_dir, db, readers, query) = store(1, 30);
        let readers = Arc::new(readers);
        let (seen, mut first) = tokio::sync::mpsc::unbounded_channel();
        let answer = tokio::spawn({
            let readers = readers.clone();
            async move {
                readers
                    .answer(query, Ok, |_| {
                        seen.send(()).unwrap();
                        std::future::pending()
                    })
                    .await
            }
        });
        first.recv().await.unwrap();
        db.execute_batch("INSERT INTO mail VALUES('later','new')")
            .unwrap();
        assert!(pinned(&db));
        assert_eq!((readers.answering.free(), readers.long.free()), (1, 0));
        answer.abort();
        assert!(answer.await.unwrap_err().is_cancelled());
        assert_eq!((readers.answering.free(), readers.long.free()), (1, 1));
        unpinned(&db).await;
    }

    #[tokio::test]
    async fn slow_receivers_hold_a_bounded_number_of_snapshots_for_a_bounded_time() {
        let (_dir, db, mut readers, query) = store(2, 30);
        readers.stalled = Duration::from_millis(700);
        let readers = Arc::new(readers);
        let (seen, mut first) = tokio::sync::mpsc::unbounded_channel();
        let mut answers = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let (readers, query, seen) = (readers.clone(), query.clone(), seen.clone());
            answers.spawn(async move {
                let stuck = |_| {
                    seen.send(()).unwrap();
                    std::future::pending()
                };
                readers.answer(query, Ok, stuck).await
            });
        }
        first.recv().await.unwrap();
        first.recv().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        // Two are on their way; the others hold no snapshot, and a short query passes them all.
        assert!(first.try_recv().is_err());
        assert_eq!((readers.answering.free(), readers.long.free()), (2, 0));
        let short = Query {
            take: 1,
            ..query.clone()
        };
        let answer = readers.answer(short, Ok, |_| async { Ok(()) });
        tokio::time::timeout(Duration::from_millis(400), answer)
            .await
            .unwrap()
            .unwrap();
        while let Some(answer) = answers.join_next().await {
            assert!(answer.unwrap().unwrap_err().to_string().contains("in time"));
        }
        assert_eq!((readers.answering.free(), readers.long.free()), (2, 2));
        unpinned(&db).await;
    }

    #[tokio::test]
    async fn an_answer_ends_when_it_takes_too_long_in_all() {
        let (_dir, db, mut readers, query) = store(1, 30);
        readers.longest = Duration::from_millis(300);
        let slowly = |_| async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(())
        };
        let answer = Arc::new(readers).answer(query, Ok, slowly).await;
        assert!(answer.unwrap_err().to_string().contains("in time"));
        unpinned(&db).await;
    }

    // Which row a batch of `store`'s begins with: 500 KB rows are a batch each, four batches a part.
    fn first(rows: &[Row]) -> usize {
        rows[0].id.split_once('\0').unwrap().1.parse().unwrap()
    }

    #[tokio::test]
    async fn receivers_that_hang_at_the_end_hold_up_no_other_answer() {
        let (_dir, db, mut readers, query) = store(1, 6);
        readers.longest = Duration::from_millis(1500);
        let readers = Arc::new(readers);
        let (at_end, mut hangs) = tokio::sync::mpsc::unbounded_channel();
        let hanging = tokio::spawn({
            let (readers, query) = (readers.clone(), query.clone());
            async move {
                let send = |rows: Vec<Row>| {
                    let last = first(&rows) >= 4;
                    let at_end = at_end.clone();
                    async move {
                        if last {
                            at_end.send(()).unwrap();
                            std::future::pending::<()>().await;
                        }
                        Ok(())
                    }
                };
                readers.answer(query, Ok, send).await
            }
        });
        hangs.recv().await.unwrap();
        unpinned(&db).await;
        let next = readers.answer(query, Ok, |_| async { Ok(()) });
        tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .expect("a receiver that hangs keeps the place")
            .unwrap();
        // It ends too, some time.
        let hung = tokio::time::timeout(Duration::from_secs(5), hanging).await;
        let hung = hung.expect("hangs for good").unwrap();
        assert!(hung.unwrap_err().to_string().contains("in time"));
        assert_eq!((readers.answering.free(), readers.long.free()), (1, 1));
    }

    #[tokio::test]
    async fn a_snapshot_does_not_wait_for_a_slot_beyond_its_time() {
        let (_dir, db, mut readers, query) = store(1, 30);
        readers.longest = Duration::from_millis(400);
        let readers = Arc::new(readers);
        let taken = Arc::new(Mutex::new(None));
        let (others, slots) = (taken.clone(), readers.answering.clone());
        let answer = readers.answer(query, Ok, move |_| {
            let (others, slots) = (others.clone(), slots.clone());
            async move {
                let free = slots.try_slot();
                others.lock().unwrap().get_or_insert_with(|| free.unwrap());
                Ok(())
            }
        });
        let answer = tokio::time::timeout(Duration::from_secs(5), answer).await;
        let answer = answer.expect("waits for a slot with its snapshot");
        assert!(answer.unwrap_err().to_string().contains("in time"));
        unpinned(&db).await;
        assert_eq!(readers.long.free(), 1);
    }

    #[tokio::test]
    async fn a_receiver_that_is_always_ready_does_not_stretch_the_time() {
        let (_dir, db, mut readers, query) = store(1, 30);
        readers.longest = Duration::from_millis(300);
        let mut sent = 0;
        let answer = Arc::new(readers)
            .answer(query, Ok, |_| {
                sent += 1;
                std::thread::sleep(Duration::from_millis(50));
                std::future::ready(Ok(()))
            })
            .await;
        assert!(answer.unwrap_err().to_string().contains("in time"));
        assert!(sent < 15, "{sent}");
        unpinned(&db).await;
    }

    #[tokio::test]
    async fn parts_come_in_the_order_of_the_query() {
        let (_dir, db, readers, mut query) = store(2, 30);
        db.execute_batch(
            "ALTER TABLE mail ADD COLUMN kind TEXT COLLATE NOCASE;
            ALTER TABLE mail ADD COLUMN rank;
            UPDATE mail SET kind=CASE id%4 WHEN 0 THEN 'a' WHEN 1 THEN 'A' WHEN 2 THEN 'b' END,
                rank=CASE id%3 WHEN 0 THEN id/5 WHEN 1 THEN id*1.5 ELSE 'r'||id%2 END",
        )
        .unwrap();
        let readers = Arc::new(readers);
        for (order, predicate, take) in [
            ("id", "1", 1000),
            ("id DESC", "id <> ?", 1000),
            ("kind, rank DESC", "id <> ?1", 1000),
            ("rank DESC NULLS LAST, kind", "kind IS NOT ?", 1000),
            ("length(value), id%7", "1", 13),
            ("kind DESC", "1", 12),
        ] {
            query.order = order.into();
            query.predicate = predicate.into();
            query.params = match predicate.contains('?') {
                true => vec![Bound(Value::Text("007".into()))],
                false => vec![],
            };
            query.take = take;
            let mut whole = Vec::new();
            let mut take_all = |row| {
                whole.push(row);
                Ok(())
            };
            // Not `db`: it still has the statements of before the new columns.
            readers
                .snapshot(|db| query.visit(db, &mut take_all))
                .unwrap();
            let mut parts = Vec::new();
            let send = |rows: Vec<Row>| {
                parts.extend(rows);
                std::future::ready(Ok(()))
            };
            readers.answer(query.clone(), Ok, send).await.unwrap();
            let ids = |rows: &[Row]| rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
            assert_eq!(ids(&whole), ids(&parts), "{order}");
            assert!(
                whole.len() > 8 && whole == parts,
                "{order}: {} rows",
                whole.len()
            );
        }
    }
}
