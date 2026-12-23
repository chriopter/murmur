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

/// A receiver that takes nothing for this long has given up its answer, and no answer keeps its snapshot for longer
/// than `LONGEST`: the WAL holds what a snapshot needs.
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
        let query = Arc::new(query);
        let mut place = None;
        let mut started = Instant::now();
        let mut at = None;
        loop {
            let (readers, asked) = (self.clone(), query.clone());
            let read = move || {
                let (db, offset) = match at {
                    Some(at) => at,
                    None => {
                        let db = readers.take()?;
                        db.execute_batch("BEGIN").map_err(err)?;
                        (db, 0)
                    }
                };
                let (batches, next) = asked.part(&db, offset)?;
                let batches = batches
                    .into_iter()
                    .map(encode)
                    .collect::<Result<Vec<_>>>()?;
                let Some(offset) = next else {
                    db.execute_batch("COMMIT").map_err(err)?;
                    readers.give_back(db);
                    return Ok((batches, None));
                };
                Ok((batches, Some((db, offset))))
            };
            let (batches, next) = self.answering.run(read).await?;
            at = next;
            if at.is_some() && place.is_none() {
                place = self.long.try_slot();
                if place.is_none() {
                    // Nothing is sent yet: wait without the snapshot, and read again from a new one.
                    at = None;
                    drop(batches);
                    place = Some(self.long.slot().await);
                    started = Instant::now();
                    continue;
                }
            }
            for batch in batches {
                if at.is_none() {
                    // The last part: no snapshot is left that waiting could hold.
                    send(batch).await?;
                    continue;
                }
                let until = (Instant::now() + self.stalled).min(started + self.longest);
                tokio::time::timeout_at(until, send(batch))
                    .await
                    .map_err(|_| err("the answer to a query was not taken in time"))??;
            }
            if at.is_none() {
                return Ok(());
            }
        }
    }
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
        self.scan(db, 0, |row| emit(row).map(|()| true)).map(|_| ())
    }
    /// The rows from `offset` on, until `emit` does not take one (false). Then: that row's offset.
    fn scan(
        &self,
        db: &Connection,
        mut offset: i64,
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
    /// The next batches from `offset` on, and where the part after them begins, if there is one. Most answers are one
    /// part; reading several batches at a time keeps a long one from running its statement for each.
    fn part(&self, db: &Connection, offset: i64) -> Result<(Vec<Vec<Row>>, Option<i64>)> {
        const BATCH: usize = 900 * 1024;
        const BATCHES: usize = 4;
        let mut batches = Vec::new();
        let mut batch = Vec::new();
        let mut size = 0;
        let next = self.scan(db, offset, |row| {
            let bytes = row.id.len() + row.value.len() + 32;
            if !batch.is_empty() && size + bytes >= BATCH {
                batches.push(std::mem::take(&mut batch));
                size = 0;
                if batches.len() == BATCHES {
                    return Ok(false);
                }
            }
            size += bytes;
            batch.push(row);
            Ok(true)
        })?;
        if !batch.is_empty() {
            batches.push(batch);
        }
        Ok((batches, next))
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
}
