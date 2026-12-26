use crate::limit::Limit;
use crate::relation::{Relation, literal};
use crate::{
    Result, Row, Value,
    append::{self, Store},
    err,
    value::Bound,
};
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
    /// `append.db`, whose rows are read with those of `stray.db` as one table.
    append: Option<Store>,
}

impl Readers {
    /// `queries`: how many are answered at once, how many long answers are on their way at once, and how many idle
    /// connections stay open.
    pub fn new(path: PathBuf, queries: usize, append: Option<Store>) -> Self {
        Self {
            path,
            keep: queries,
            answering: Limit::new(queries),
            long: Limit::new(queries),
            stalled: STALLED,
            longest: LONGEST,
            idle: Mutex::default(),
            points: Default::default(),
            append,
        }
    }

    fn open(&self) -> Result<Connection> {
        use rusqlite::OpenFlags;
        let db = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(err)?;
        self.attach(&db)?;
        Ok(db)
    }
    /// The rows of both stores as one table in `db`, if there is `append.db`.
    pub fn attach(&self, db: &Connection) -> Result<()> {
        self.append
            .as_ref()
            .map_or(Ok(()), |append| append.attach(db, &self.path))
    }
    #[cfg(test)]
    pub fn attach_all(&self, db: &Connection) -> Result<()> {
        match self.append.as_ref().filter(|_| append::raw::on()) {
            Some(append) => append::raw::attach_all(db, append, &self.path),
            None => Ok(()),
        }
    }
    /// Whether the table is read from both stores.
    pub fn both(&self, table: &str) -> bool {
        self.append.is_some() && table == append::table_name()
    }
    /// Whether `append.db` knows the row to be deleted.
    pub fn gone(&self, id: &str) -> bool {
        let append = self.append.as_ref();
        append
            .zip(append::own(id))
            .is_some_and(|(append, id)| append.gone(id))
    }
    pub fn append_state(&self) -> Option<append::AppendState> {
        self.append.as_ref()?.state()
    }
    pub fn deleted_ids(&self, ids: &[String]) -> Result<Vec<String>> {
        // All of these first: a deletion goes from `append.db` to `stray.db` only.
        let ours: Vec<bool> = ids.iter().map(|id| self.gone(id)).collect();
        let mut deleted = self.snapshot(|db| deleted_ids(db, ids))?;
        let known: std::collections::BTreeSet<_> = deleted.iter().cloned().collect();
        let ours = ids
            .iter()
            .zip(ours)
            .filter(|(id, gone)| *gone && !known.contains(*id));
        deleted.extend(ours.map(|(id, _)| id.clone()));
        Ok(deleted)
    }
    /// One state for all statements until `end`; of `append.db` too.
    fn begin(&self, db: &Connection) -> Result<()> {
        let hold = if self.append.is_some() {
            "BEGIN; SELECT append_hold()"
        } else {
            "BEGIN"
        };
        db.execute_batch(hold).map_err(err)
    }
    fn end(&self, db: &Connection) -> Result<()> {
        let let_go = if self.append.is_some() {
            "SELECT append_let_go(); COMMIT"
        } else {
            "COMMIT"
        };
        db.execute_batch(let_go).map_err(err)
    }

    pub fn point(&self) -> Result<&Connection> {
        self.points.get_or_try(|| self.open())
    }

    pub fn snapshot<T>(&self, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let db = self.take()?;
        self.begin(&db)?;
        let result = read(&db);
        // One that cannot end its transaction is closed.
        if self.end(&db).is_ok() {
            self.give_back(db);
        }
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
                        readers.begin(&db)?;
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
                readers.end(&open.db)?;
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

/// The rows of an answer after the parts it had.
#[derive(Default)]
struct Rest {
    // The next rows' ids, in the query's order.
    ids: std::collections::VecDeque<Value>,
    // The rows of the pages read: those in `ids`, and all before them.
    offset: i64,
    // No page is left.
    all: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Query {
    pub table: String,
    pub predicate: String,
    pub params: Vec<Bound>,
    pub order: String,
    pub take: i64,
    /// Asked of this node's own table, in which deleted rows may still lie (`Relation::collected`). Not sent: whoever
    /// answers knows it of its own.
    #[serde(skip)]
    pub collected: bool,
}
pub(crate) const PAGE_LIMIT: i64 = 4096;

impl Query {
    pub fn visit(&self, db: &Connection, mut emit: impl FnMut(Row) -> Result<()>) -> Result<()> {
        let relation = self.relation(db)?;
        let mut stmt = db.prepare_cached(&self.sql(&relation, "")).map_err(err)?;
        let mut rest = Rest::default();
        while !rest.all {
            self.page(&mut stmt, &mut rest, |r| emit(whole_row(r).map_err(err)?))?;
        }
        Ok(())
    }
    fn relation(&self, db: &Connection) -> Result<Relation> {
        db.set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
            .map_err(err)?;
        if self.take < 0 {
            return Err(err("invalid stray page size"));
        }
        Relation::load(db, &self.table)
    }
    fn sql(&self, relation: &Relation, more: &str) -> String {
        // Where the predicate names the table again (`id=(SELECT min(id) FROM ..)`), it has to miss them as well: a
        // member asking may be of a version that knows of none. Not materialized: each look keeps the table's indexes.
        let (again, from, live) = if self.collected {
            let (table, live) = (&relation.table, relation.live(&self.table));
            (
                format!(
                    "WITH {table} AS NOT MATERIALIZED (SELECT * FROM main.{table} WHERE {live}) "
                ),
                "main.",
                format!(" AND {live}"),
            )
        } else {
            // Not `main.`: the rows of both stores, where the connection has them (`Readers::attach`).
            Default::default()
        };
        format!(
            "{again}SELECT {}||char(0)||id,{}{more} FROM {from}{} WHERE ({}){live} ORDER BY {}, id LIMIT ? OFFSET ?",
            literal(&self.table),
            relation.payload(),
            relation.table,
            self.predicate,
            self.order
        )
    }
    /// Run the statement for the page after those `rest` had.
    fn page(
        &self,
        stmt: &mut rusqlite::Statement,
        rest: &mut Rest,
        mut emit: impl FnMut(&rusqlite::Row) -> Result<()>,
    ) -> Result<()> {
        let page = (self.take - rest.offset).min(PAGE_LIMIT);
        let bounds = [Value::Integer(page), Value::Integer(rest.offset)];
        let bindings = self.params.iter().map(|p| &p.0).chain(&bounds);
        let mut rows = stmt.query(params_from_iter(bindings)).map_err(err)?;
        let mut count = 0;
        while let Some(row) = rows.next().map_err(err)? {
            emit(row)?;
            count += 1;
        }
        rest.offset += count;
        rest.all = count < page || rest.offset == self.take;
        Ok(())
    }
    /// The next batches of the answer; `rest` becomes None with the last. A page's statement runs once and to its end:
    /// what is more than this part takes is kept as ids, and later parts read those rows by id. Run again for each
    /// part, it would read, and often sort, all rows each time; and a second statement for the ids could order them
    /// differently (`ORDER BY 2`, `random()`).
    fn part(&self, db: &Connection, rest: &mut Option<Rest>) -> Result<Vec<Vec<Row>>> {
        let mut batches = Batches::default();
        let mut left = rest.take().unwrap_or_default();
        let relation = self.relation(db)?;
        // The third column below is this side's own: an order by it is refused, as everywhere else.
        db.prepare_cached(&self.sql(&relation, "")).map_err(err)?;
        loop {
            if !left.ids.is_empty() {
                let mut by_id = db
                    .prepare_cached(&format!(
                        "SELECT {}||char(0)||id,{} FROM {} WHERE id=?",
                        literal(&self.table),
                        relation.payload(),
                        relation.table
                    ))
                    .map_err(err)?;
                while let Some(id) = left.ids.front() {
                    let row = by_id.query_row([id], whole_row).map_err(err)?;
                    if !batches.add(row) {
                        *rest = Some(left);
                        return Ok(batches.finish());
                    }
                    left.ids.pop_front();
                }
            }
            if left.all {
                return Ok(batches.finish());
            }
            let mut ids = std::mem::take(&mut left.ids);
            let mut stmt = db
                .prepare_cached(&self.sql(&relation, ",id"))
                .map_err(err)?;
            self.page(&mut stmt, &mut left, |r| {
                if !ids.is_empty() || !batches.add(whole_row(r).map_err(err)?) {
                    ids.push_back(r.get(2).map_err(err)?);
                }
                Ok(())
            })?;
            left.ids = ids;
        }
    }
}

fn whole_row(r: &rusqlite::Row) -> rusqlite::Result<Row> {
    Ok(Row {
        id: r.get(0)?,
        value: r.get(1)?,
        blob: None,
    })
}

/// Rows in batches of about 900 KB, as many as one part has.
#[derive(Default)]
struct Batches {
    done: Vec<Vec<Row>>,
    batch: Vec<Row>,
    size: usize,
}
impl Batches {
    /// False if this part is full and does not take the row.
    fn add(&mut self, row: Row) -> bool {
        const BATCH: usize = 900 * 1024;
        const BATCHES: usize = 4;
        let bytes = row.id.len() + row.value.len() + 32;
        if !self.batch.is_empty() && self.size + bytes >= BATCH {
            self.done.push(std::mem::take(&mut self.batch));
            self.size = 0;
        }
        if self.done.len() == BATCHES {
            return false;
        }
        self.size += bytes;
        self.batch.push(row);
        true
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
        // `deleted`, empty here: a predicate that reads the table a second time has to leave out what is deleted itself
        // (`Config::collect_deletes`), and runs here too.
        db.execute_batch("CREATE TABLE records(id TEXT PRIMARY KEY,deleted INTEGER); BEGIN")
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
                .execute("INSERT OR IGNORE INTO records(id) VALUES(?)", [&hit.id])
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
        collected: false,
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
        collected: false,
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
            collected: false,
        };
        (dir, db, Readers::new(path, queries, None), query)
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
    async fn a_long_answer_leaves_out_what_is_deleted_and_still_lies_there() {
        let (_dir, db, readers, mut query) = store(1, 30);
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS records(id TEXT PRIMARY KEY,deleted INTEGER);
            INSERT INTO records(id,deleted) SELECT 'mail'||char(0)||id,1 FROM mail WHERE id%3=0",
        )
        .unwrap();
        query.collected = true;
        let mut got = Vec::new();
        Arc::new(readers)
            .answer(query, Ok, |rows| {
                got.extend(rows.into_iter().map(|r| r.id));
                async { Ok(()) }
            })
            .await
            .unwrap();
        let live = (0..30).filter(|i| i % 3 != 0);
        assert_eq!(
            got,
            live.map(|i| format!("mail\0{i:03}")).collect::<Vec<_>>()
        );
    }

    // As a member of a version before `collect_deletes` asks: its predicate says nothing of deleted rows. The second look
    // still goes by the index.
    #[test]
    fn a_second_look_at_the_table_misses_the_deleted_too() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE mail(id TEXT PRIMARY KEY, box TEXT); CREATE INDEX by_box ON mail(box,id);
            CREATE TABLE records(id TEXT PRIMARY KEY,deleted INTEGER);
            INSERT INTO mail VALUES('1','a'),('2','a'),('3','a'),('4','b'),('5','c');
            INSERT INTO records VALUES('mail'||char(0)||'1',7),('mail'||char(0)||'2',7),('mail'||char(0)||'5',7),
                ('mail'||char(0)||'3',NULL)",
        )
        .unwrap();
        let ask = |predicate: &str, collected: bool| {
            let query = Query {
                table: "mail".into(),
                predicate: predicate.into(),
                params: vec![],
                order: "id".into(),
                take: 10,
                collected,
            };
            let mut ids = Vec::new();
            query
                .visit(&db, |row| {
                    ids.push(row.id.split_once('\0').unwrap().1.to_owned());
                    Ok(())
                })
                .unwrap();
            let sql = query.sql(&Relation::load(&db, "mail").unwrap(), "");
            let mut plan = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let plan: Vec<String> = plan
                .query_map([10, 0], |r| r.get(3))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            assert!(!plan.iter().any(|p| p.contains("MATERIALIZE")), "{plan:?}");
            assert!(plan.iter().any(|p| p.contains("by_box (box=")), "{plan:?}");
            ids
        };
        let oldest = "id IN (SELECT (SELECT min(m.id) FROM mail m WHERE m.box=w.value) FROM json_each('[\"a\",\"b\",\"c\"]') w)";
        assert_eq!(ask(oldest, true), ["3", "4"]);
        assert_eq!(ask(oldest, false), ["1", "4", "5"]);
        let room = "id=(SELECT min(id) FROM mail WHERE box='a') AND NOT EXISTS (SELECT 1 FROM mail WHERE box='a' LIMIT 1 OFFSET 1)";
        assert_eq!(ask(room, true), ["3"]);
        assert!(ask(room, false).is_empty());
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

    // The rows of `query` as one statement gives them, and as the parts of an answer do.
    async fn both(readers: &Arc<Readers>, query: &Query) -> (Vec<Row>, Vec<Row>, usize) {
        let mut whole = Vec::new();
        let mut take_all = |row| {
            whole.push(row);
            Ok(())
        };
        readers
            .snapshot(|db| query.visit(db, &mut take_all))
            .unwrap();
        let (mut parts, mut batches) = (Vec::new(), 0);
        let send = |rows: Vec<Row>| {
            parts.extend(rows);
            batches += 1;
            std::future::ready(Ok(()))
        };
        readers.answer(query.clone(), Ok, send).await.unwrap();
        (whole, parts, batches)
    }

    #[tokio::test]
    async fn an_order_means_the_same_in_every_part() {
        let schemas = [
            ("id TEXT PRIMARY KEY, value TEXT NOT NULL", "text"),
            ("id TEXT COLLATE NOCASE PRIMARY KEY, value TEXT", "nocase"),
            ("id INTEGER PRIMARY KEY, value TEXT", "integer"),
            ("id PRIMARY KEY, value TEXT, kind TEXT", "untyped"),
        ];
        for (columns, name) in schemas {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("stray.db");
            let db = Connection::open(&path).unwrap();
            let create = format!("PRAGMA journal_mode=WAL; CREATE TABLE mail({columns})");
            db.execute_batch(&create).unwrap();
            for i in 0..14 {
                // 1 to 14 as text and as numbers sort differently, a to n in both cases too; so do the values.
                let id = match name {
                    "integer" => Value::Integer(i + 1),
                    "untyped" if i % 2 == 0 => Value::Integer(i + 1),
                    "untyped" => Value::Text((i + 1).to_string()),
                    _ if i % 2 == 0 => Value::Text(char::from(b'a' + i as u8).into()),
                    _ => Value::Text(char::from(b'A' + i as u8).into()),
                };
                let value = format!("{}{}", i * 5 % 14, "x".repeat(500_000));
                db.execute("INSERT INTO mail(id,value) VALUES(?,?)", (id, value))
                    .unwrap();
            }
            let readers = Arc::new(Readers::new(path, 2, None));
            for order in [
                "1",
                "1 DESC",
                "2",
                "2 DESC, 1",
                "1 COLLATE NOCASE DESC",
                "id COLLATE BINARY",
                "\"value\"",
                "mail.value DESC",
                "lower(id), value",
                "'mail'||char(0)||id DESC",
                "(SELECT count(*) FROM mail m WHERE m.value<mail.value)",
                "CASE WHEN id > 'f' THEN 1 ELSE 2 END, 2",
            ] {
                for take in [1000, 11] {
                    let query = Query {
                        table: "mail".into(),
                        predicate: "1".into(),
                        params: vec![],
                        order: order.into(),
                        take,
                        collected: false,
                    };
                    let (whole, parts, batches) = both(&readers, &query).await;
                    let ids = |rows: &[Row]| rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
                    assert_eq!(ids(&whole), ids(&parts), "{name} by {order}, {take}");
                    assert!(whole == parts, "{name} by {order}, {take}");
                    assert!(whole.len() as i64 == take.min(14) && batches > 8);
                }
            }
            // No two runs of this one agree: still every row once, and as many as asked for.
            for take in [1000, 11] {
                let query = Query {
                    table: "mail".into(),
                    predicate: "1".into(),
                    params: vec![],
                    order: "random()".into(),
                    take,
                    collected: false,
                };
                let (_, parts, _) = both(&readers, &query).await;
                let ids: std::collections::BTreeSet<_> = parts.iter().map(|r| &r.id).collect();
                assert_eq!((ids.len(), parts.len() as i64), (parts.len(), take.min(14)));
            }
        }
    }

    #[tokio::test]
    async fn an_order_by_a_column_that_is_not_there_is_refused() {
        let (_dir, _db, readers, mut query) = store(1, 2);
        let readers = Arc::new(readers);
        for order in ["3", "3 DESC"] {
            query.order = order.into();
            let answer = readers.answer(query.clone(), Ok, |_| std::future::ready(Ok(())));
            let answer = answer.await.unwrap_err();
            let visit = readers
                .snapshot(|db| query.visit(db, |_| Ok(())))
                .unwrap_err();
            assert!(answer.to_string().contains("out of range"), "{answer}");
            assert_eq!(answer.to_string(), visit.to_string());
        }
    }

    #[tokio::test]
    async fn parts_go_on_over_the_pages_of_a_statement() {
        let (_dir, db, readers, mut query) = store(2, 0);
        db.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<9000)
            INSERT INTO mail SELECT printf('%05d',i),printf('%05d',i*7919%9001)||hex(zeroblob(750)) FROM n",
        )
        .unwrap();
        let readers = Arc::new(readers);
        for (order, take) in [
            ("id", 100_000),
            ("2 DESC", 100_000),
            ("2", 4096),
            ("2", 8500),
        ] {
            query.order = order.into();
            query.take = take;
            let (whole, parts, batches) = both(&readers, &query).await;
            assert!(whole.len() as i64 == take.min(9000) && batches > 5);
            assert!(whole == parts, "{order}, {take}");
        }
    }
}
