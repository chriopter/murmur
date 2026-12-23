use crate::relation::{Relation, literal};
use crate::{Result, Row, Value, err, value::Bound};
use rusqlite::{Connection, params_from_iter};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Mutex};

/// Reuse idle connections without letting a slow query stream hold up other readers.
pub(crate) struct Readers {
    path: PathBuf,
    keep: usize,
    idle: Mutex<Vec<Connection>>,
    points: thread_local::ThreadLocal<Connection>,
}

impl Readers {
    /// `keep`: how many idle connections stay open.
    pub fn new(path: PathBuf, keep: usize) -> Self {
        Self {
            path,
            keep,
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
        let cached = self.idle.lock().unwrap().pop();
        let mut db = match cached {
            Some(db) => db,
            None => self.open()?,
        };
        let result = {
            let tx = db.transaction().map_err(err)?;
            read(&tx)
        };
        let mut idle = self.idle.lock().unwrap();
        if idle.len() < self.keep {
            idle.push(db);
        }
        result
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
                emit(row.map_err(err)?)?;
                count += 1;
            }
            offset += count;
            if count < page || offset == *take {
                break;
            }
        }
        Ok(())
    }
    pub fn pages(
        &self,
        db: &Connection,
        mut send: impl FnMut(Vec<Row>) -> Result<()>,
    ) -> Result<()> {
        const PAGE: usize = 900 * 1024;
        let mut batch = Vec::new();
        let mut size = 0;
        self.visit(db, |row| {
            let bytes = row.id.len() + row.value.len() + 32;
            if !batch.is_empty() && size + bytes >= PAGE {
                send(std::mem::take(&mut batch))?;
                size = 0;
            }
            size += bytes;
            batch.push(row);
            Ok(())
        })?;
        if !batch.is_empty() {
            send(batch)?;
        }
        Ok(())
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
